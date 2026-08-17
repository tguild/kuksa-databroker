/********************************************************************************
* Copyright (c) 2024 Contributors to the Eclipse Foundation
*
* See the NOTICE file(s) distributed with this work for additional
* information regarding copyright ownership.
*
* This program and the accompanying materials are made available under the
* terms of the Apache License 2.0 which is available at
* http://www.apache.org/licenses/LICENSE-2.0
*
* SPDX-License-Identifier: Apache-2.0
********************************************************************************/

//! Curvelog subscription filter — VISS v2 §7 curvelog-filter-operation.
//!
//! Wraps a raw broker stream and applies the Geotab curve algorithm
//! (Ramer-Douglas-Peucker) to numeric signal values before forwarding events
//! to the subscriber.  Only points that deviate by more than `maxerr` from
//! the interpolated straight-line segment between retained anchor points are
//! emitted.
//!
//! The algorithm is provided by the vendored `geotab-curve` crate
//! (lib/geotab-curve, Mozilla Public License 2.0), the same library used in
//! the Eclipse SDV Fleet Management Blueprint benchmark (Spreckley/ETAS, 2024)
//! which demonstrated ~76% data reduction on vehicle speed at a 3.8 km/h
//! error threshold.
//!
//! VISS subscribe request example:
//!   `{"filter": {"type":"curvelog", "parameter":{"maxerr":"0.5","bufsize":"100"}}}`

use std::time::SystemTime;

use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use geotab_curve::{Curve, DynamicScalarValueCurve, Sample, Save, ScalarValue, Valid};

use super::types::{
    Data, DataObject, DataPoint, Error, Path, SubscriptionErrorEvent, SubscriptionEvent,
    SubscriptionId, Timestamp, Value,
};
use crate::broker;

// ---------------------------------------------------------------------------
// Sample type for the geotab-curve engine
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct VissSignalSample {
    time: DateTime<Utc>,
    value: f32,
    save: bool,
}

impl VissSignalSample {
    fn new(time: DateTime<Utc>, value: f32) -> Self {
        Self { time, value, save: false }
    }
}

impl Sample for VissSignalSample {
    fn time(&self) -> DateTime<Utc> { self.time }
    fn set_time(&mut self, time: DateTime<Utc>) { self.time = time; }
}

impl Save for VissSignalSample {
    fn is_save(&self) -> bool { self.save }
    fn set_save(&mut self, save: bool) { self.save = save; }
}

impl Valid for VissSignalSample {
    fn is_valid(&self) -> bool { true }
}

impl ScalarValue<f32> for VissSignalSample {
    fn value(&self) -> f32 { self.value }
}

// ---------------------------------------------------------------------------
// Stream adapter
// ---------------------------------------------------------------------------

/// Wraps a broker subscription stream and applies the Geotab curvelog filter.
///
/// Non-numeric values (booleans, strings) are passed through unchanged.
/// Numeric values are buffered and run through `DynamicScalarValueCurve::reduce`
/// when the buffer is full; the final buffer is flushed when the stream ends.
pub fn apply_curvelog_filter(
    subscription_id: SubscriptionId,
    stream: impl Stream<Item = Option<broker::EntryUpdates>> + Send + 'static,
    maxerr: f64,
    bufsize: usize,
) -> impl Stream<Item = Result<SubscriptionEvent, SubscriptionErrorEvent>> + Send + 'static {
    let mut curve: DynamicScalarValueCurve<VissSignalSample, f32> =
        DynamicScalarValueCurve::with_capacity(bufsize.max(2));
    let allowed_error = maxerr as f32;

    async_stream::stream! {
        tokio::pin!(stream);

        while let Some(item) = stream.next().await {
            let sub_id = subscription_id.clone();

            match item {
                None => {
                    yield Err(SubscriptionErrorEvent {
                        subscription_id: sub_id,
                        error: Error::ServiceUnavailable,
                        ts: now(),
                    });
                }
                Some(mut entry_updates) => {
                    let Some(update) = entry_updates.updates.pop() else {
                        yield Err(SubscriptionErrorEvent {
                            subscription_id: sub_id,
                            error: Error::InternalServerError,
                            ts: now(),
                        });
                        continue;
                    };

                    let (Some(path), Some(datapoint)) =
                        (update.update.path, update.update.datapoint)
                    else {
                        yield Err(SubscriptionErrorEvent {
                            subscription_id: sub_id,
                            error: Error::InternalServerError,
                            ts: now(),
                        });
                        continue;
                    };

                    // Extract scalar string value.
                    let dp: DataPoint = datapoint.into();
                    let Value::Scalar(raw_str) = &dp.value else {
                        // Non-scalar — pass through unfiltered.
                        yield Ok(SubscriptionEvent {
                            subscription_id: sub_id,
                            data: Data::Object(DataObject {
                                path: path.into(),
                                dp,
                            }),
                            ts: now(),
                        });
                        continue;
                    };

                    let Ok(numeric) = raw_str.parse::<f32>() else {
                        // Non-numeric scalar — pass through unfiltered.
                        yield Ok(SubscriptionEvent {
                            subscription_id: sub_id,
                            data: Data::Object(DataObject {
                                path: path.into(),
                                dp,
                            }),
                            ts: now(),
                        });
                        continue;
                    };

                    let sample = VissSignalSample::new(Utc::now(), numeric);
                    curve.add_value(sample);

                    if curve.is_full() {
                        // run_on=true: carry unsaved tail into next buffer.
                        // save_last=false: last point not forced (stream continues).
                        if let Some(saved) = curve.reduce(allowed_error, true, false) {
                            for s in saved {
                                yield Ok(SubscriptionEvent {
                                    subscription_id: sub_id.clone(),
                                    data: Data::Object(DataObject {
                                        path: path.clone().into(),
                                        dp: DataPoint {
                                            value: Value::Scalar(s.value.to_string()),
                                            ts: now(),
                                        },
                                    }),
                                    ts: now(),
                                });
                            }
                        }
                    }
                }
            }
        }

        // Stream ended — flush remaining buffer, forcing last point saved.
        if let Some(saved) = curve.reduce(allowed_error, false, true) {
            for s in saved {
                yield Ok(SubscriptionEvent {
                    subscription_id: subscription_id.clone(),
                    data: Data::Object(DataObject {
                        path: Path::from("".to_string()),
                        dp: DataPoint {
                            value: Value::Scalar(s.value.to_string()),
                            ts: now(),
                        },
                    }),
                    ts: now(),
                });
            }
        }
    }
}

fn now() -> Timestamp {
    SystemTime::now().into()
}

// ---------------------------------------------------------------------------
// Unit tests (algorithm properties, no broker dependency)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, TimeZone};

    fn utc(sec: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap() + Duration::seconds(sec)
    }

    fn run_curve(points: &[(i64, f32)], maxerr: f32, bufsize: usize) -> Vec<f32> {
        let mut curve: DynamicScalarValueCurve<VissSignalSample, f32> =
            DynamicScalarValueCurve::with_capacity(bufsize);
        let mut saved = vec![];
        for &(t, v) in points {
            curve.add_value(VissSignalSample::new(utc(t), v));
            if curve.is_full() {
                // run_on=true carries the unsaved tail into the next buffer.
                if let Some(iter) = curve.reduce(maxerr, true, false) {
                    saved.extend(iter.map(|s| s.value));
                }
            }
        }
        // Flush remainder, force-saving the last point.
        if let Some(iter) = curve.reduce(maxerr, false, true) {
            saved.extend(iter.map(|s| s.value));
        }
        saved
    }

    #[test]
    fn straight_line_is_heavily_reduced() {
        // 20 perfectly linear points through a 7-point buffer: only anchors
        // survive across streaming windows.  Output must be << input length.
        let pts: Vec<(i64, f32)> = (0..20).map(|i| (i, i as f32 * 2.0)).collect();
        let saved = run_curve(&pts, 0.5, 7);
        assert!(
            saved.len() < pts.len() / 2,
            "straight line poorly reduced ({} out of {}): {saved:?}",
            saved.len(), pts.len()
        );
    }

    #[test]
    fn spike_is_retained() {
        // Sharp spike in a 10-point series using a 7-point buffer.
        // 50.0 against a 0.0 baseline far exceeds maxerr=0.5 and must survive.
        let pts: Vec<(i64, f32)> = vec![
            (0, 0.0), (1, 0.0), (2, 0.0), (3, 0.0), (4, 0.0),
            (5, 50.0), (6, 50.0), (7, 0.0), (8, 0.0), (9, 0.0),
        ];
        let saved = run_curve(&pts, 0.5, 7);
        assert!(saved.contains(&50.0), "spike missing from output: {saved:?}");
    }

    #[test]
    fn speed_data_reduction_fmd_threshold() {
        // FMD specifies 3.8 km/h epsilon for Vehicle.Speed.
        // 30 nearly-constant-speed points through a 10-point buffer should reduce significantly.
        let pts: Vec<(i64, f32)> = (0..30).map(|i| (i, 100.0_f32 + i as f32 * 0.05)).collect();
        let saved = run_curve(&pts, 3.8, 10);
        assert!(
            saved.len() < pts.len() / 2,
            "FMD 3.8 km/h should reduce 30 near-straight pts, got {}: {saved:?}",
            saved.len()
        );
    }

    #[test]
    fn streaming_spike_retained_across_buffers() {
        // Spike in the second buffer window must still survive end-to-end.
        let pts: Vec<(i64, f32)> = vec![
            (0, 0.0), (1, 0.0), (2, 0.0), (3, 0.0), (4, 0.0),   // window 1: flat
            (5, 50.0), (6, 50.0), (7, 0.0), (8, 0.0), (9, 0.0), // window 2: spike
        ];
        let saved = run_curve(&pts, 0.5, 5);
        assert!(saved.contains(&50.0), "spike across buffer boundary missing: {saved:?}");
        assert!(saved.len() < pts.len(), "should reduce raw 10 pts: {saved:?}");
    }
}
