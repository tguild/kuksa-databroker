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
//! Wraps a raw broker stream and applies the Ramer-Douglas-Peucker (RDP)
//! algorithm to the numeric signal values.  Only points that deviate by more
//! than `maxerr` from the straight-line segment between the last retained
//! point and the current endpoint are forwarded to the subscriber.
//!
//! Algorithm reference:
//!   Geotab open-source curve library (MPL-2.0)
//!   <https://github.com/Geotab/curve>
//!
//!   VISSR reference implementation (Apache-2.0)
//!   <https://github.com/w3c/automotive-viss2/blob/master/server/vissv2server/serviceMgr/curvelog.go>
//!
//! The VISS spec example:
//!   `{"filter": {"type":"curvelog", "parameter":{"maxerr":"0.5","bufsize":"100"}}}`

use std::collections::VecDeque;
use std::time::SystemTime;

use futures::stream::Stream;
use futures::StreamExt;

use super::types::{
    Data, DataObject, DataPoint, Path, SubscriptionErrorEvent, SubscriptionEvent, SubscriptionId,
    Value,
};
use crate::broker;

/// A single (timestamp_ms, numeric_value) sample buffered for the RDP pass.
#[derive(Clone, Copy)]
struct Sample {
    time_ms: f64,
    value: f64,
}

/// State machine that applies RDP per subscription path.
pub struct CurvelogState {
    maxerr: f64,
    bufsize: usize,
    buf: VecDeque<Sample>,
    /// The last sample that was forwarded to the subscriber.
    last_sent: Option<Sample>,
}

impl CurvelogState {
    pub fn new(maxerr: f64, bufsize: usize) -> Self {
        Self {
            maxerr,
            bufsize: bufsize.max(2),
            buf: VecDeque::with_capacity(bufsize.max(2)),
            last_sent: None,
        }
    }

    /// Feed a new raw sample.  Returns the samples that should be forwarded
    /// after the RDP pass (may be empty if the buffer is not yet full and no
    /// significant deviation is detected).
    pub fn push(&mut self, time_ms: f64, value: f64) -> Vec<f64> {
        self.buf.push_back(Sample { time_ms, value });

        if self.buf.len() >= self.bufsize {
            self.flush()
        } else {
            // Not enough data yet — only emit if the current tail already
            // deviates too much from the last sent point.
            if let Some(last) = self.last_sent {
                let head = self.buf.front().copied().unwrap_or(last);
                let tail = Sample { time_ms, value };
                if perpendicular_error(last, tail, tail) > self.maxerr {
                    return self.flush();
                }
                let _ = head; // suppress unused warning
            }
            vec![]
        }
    }

    /// Force-flush remaining buffer (e.g. on stream end).
    pub fn flush(&mut self) -> Vec<f64> {
        if self.buf.is_empty() {
            return vec![];
        }

        let samples: Vec<Sample> = self.buf.drain(..).collect();
        let retained = rdp_reduce(&samples, self.maxerr);

        // Update last_sent
        if let Some(&last) = retained.last() {
            self.last_sent = Some(samples[last]);
        }

        retained
            .into_iter()
            .map(|idx| samples[idx].value)
            .collect()
    }
}

/// Vertical (perpendicular in time-value space) error of `mid` relative to
/// the segment `[first, last]`.  Matches the Geotab Rust implementation's
/// default error metric.
fn perpendicular_error(first: Sample, last: Sample, mid: Sample) -> f64 {
    let dt = last.time_ms - first.time_ms;
    if dt.abs() < f64::EPSILON {
        // Degenerate segment — use absolute difference.
        return (mid.value - first.value).abs();
    }
    // Interpolated value at mid.time_ms along the segment.
    let t = (mid.time_ms - first.time_ms) / dt;
    let interpolated = first.value + t * (last.value - first.value);
    (mid.value - interpolated).abs()
}

/// Recursive Ramer-Douglas-Peucker.  Returns the indices within `samples`
/// that should be retained.
fn rdp_reduce(samples: &[Sample], maxerr: f64) -> Vec<usize> {
    if samples.len() <= 2 {
        return (0..samples.len()).collect();
    }

    let first = samples[0];
    let last = *samples.last().unwrap();

    let (max_err_idx, max_err) = samples[1..samples.len() - 1]
        .iter()
        .enumerate()
        .map(|(i, s)| (i + 1, perpendicular_error(first, last, *s)))
        .fold((0, 0.0_f64), |(ai, ae), (i, e)| {
            if e > ae { (i, e) } else { (ai, ae) }
        });

    if max_err > maxerr {
        let mut left = rdp_reduce(&samples[..=max_err_idx], maxerr);
        let right: Vec<usize> = rdp_reduce(&samples[max_err_idx..], maxerr)
            .into_iter()
            .skip(1) // avoid duplicate at split point
            .map(|i| i + max_err_idx)
            .collect();
        left.extend(right);
        left
    } else {
        vec![0, samples.len() - 1]
    }
}

/// Wraps a broker subscription stream and applies the curvelog filter.
///
/// The returned stream yields only the datapoints that survive the RDP pass.
/// Non-numeric values (booleans, strings) are passed through unchanged.
pub fn apply_curvelog_filter(
    subscription_id: SubscriptionId,
    stream: impl Stream<Item = Option<broker::EntryUpdates>> + Send + 'static,
    maxerr: f64,
    bufsize: usize,
) -> impl Stream<Item = Result<SubscriptionEvent, SubscriptionErrorEvent>> + Send + 'static {
    let mut state = CurvelogState::new(maxerr, bufsize);

    async_stream::stream! {
        tokio::pin!(stream);

        while let Some(item) = stream.next().await {
            let ts: super::types::Timestamp = SystemTime::now().into();
            let sub_id = subscription_id.clone();

            match item {
                None => {
                    yield Err(SubscriptionErrorEvent {
                        subscription_id: sub_id,
                        error: super::types::Error::ServiceUnavailable,
                        ts,
                    });
                }
                Some(mut entry_updates) => {
                    let Some(update) = entry_updates.updates.pop() else {
                        yield Err(SubscriptionErrorEvent {
                            subscription_id: sub_id,
                            error: super::types::Error::InternalServerError,
                            ts,
                        });
                        continue;
                    };

                    let (Some(path), Some(datapoint)) = (update.update.path, update.update.datapoint) else {
                        yield Err(SubscriptionErrorEvent {
                            subscription_id: sub_id,
                            error: super::types::Error::InternalServerError,
                            ts,
                        });
                        continue;
                    };

                    // Try to parse the value as f64 for curve filtering.
                    // Non-numeric values are forwarded without filtering.
                    let viss_dp: DataPoint = datapoint.clone().into();
                    let raw_value_str = match &viss_dp.value {
                        Value::Scalar(s) => s.clone(),
                        _ => {
                            // Non-scalar — pass through.
                            yield Ok(SubscriptionEvent {
                                subscription_id: sub_id,
                                data: Data::Object(DataObject {
                                    path: path.into(),
                                    dp: datapoint.into(),
                                }),
                                ts,
                            });
                            continue;
                        }
                    };

                    match raw_value_str.parse::<f64>() {
                        Err(_) => {
                            // Non-numeric scalar — pass through.
                            yield Ok(SubscriptionEvent {
                                subscription_id: sub_id,
                                data: Data::Object(DataObject {
                                    path: path.into(),
                                    dp: datapoint.into(),
                                }),
                                ts,
                            });
                        }
                        Ok(numeric_value) => {
                            let time_ms = {
                                let t: super::types::Timestamp = SystemTime::now().into();
                                // Use UNIX ms as floating-point time axis.
                                SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_secs_f64() * 1000.0)
                                    .unwrap_or(0.0)
                            };
                            let _ = time_ms; // used below

                            let time_ms = SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs_f64() * 1000.0)
                                .unwrap_or(0.0);

                            let retained_values = state.push(time_ms, numeric_value);

                            for retained_v in retained_values {
                                let viss_path: Path = path.clone().into();
                                yield Ok(SubscriptionEvent {
                                    subscription_id: sub_id.clone(),
                                    data: Data::Object(DataObject {
                                        path: viss_path,
                                        dp: DataPoint {
                                            value: Value::Scalar(retained_v.to_string()),
                                            ts: SystemTime::now().into(),
                                        },
                                    }),
                                    ts: SystemTime::now().into(),
                                });
                            }
                        }
                    }
                }
            }
        }

        // Stream ended — flush any buffered samples.
        let remaining = state.flush();
        for v in remaining {
            yield Ok(SubscriptionEvent {
                subscription_id: subscription_id.clone(),
                data: Data::Object(DataObject {
                    path: Path::from("".to_string()),
                    dp: DataPoint {
                        value: Value::Scalar(v.to_string()),
                        ts: SystemTime::now().into(),
                    },
                }),
                ts: SystemTime::now().into(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn straight_line_reduces_to_endpoints() {
        let mut state = CurvelogState::new(0.5, 10);
        // Push a perfectly straight line — only endpoints should be retained.
        for i in 0..10_u32 {
            state.buf.push_back(Sample {
                time_ms: i as f64,
                value: i as f64 * 2.0,
            });
        }
        let retained = state.flush();
        assert_eq!(retained.len(), 2, "straight line should keep only endpoints");
        assert!((retained[0] - 0.0).abs() < 1e-9);
        assert!((retained[1] - 18.0).abs() < 1e-9);
    }

    #[test]
    fn spike_is_retained() {
        let mut state = CurvelogState::new(0.5, 5);
        // 0,0 -> 1,0 -> 2,10 -> 3,0 -> 4,0
        state.buf.push_back(Sample { time_ms: 0.0, value: 0.0 });
        state.buf.push_back(Sample { time_ms: 1.0, value: 0.0 });
        state.buf.push_back(Sample { time_ms: 2.0, value: 10.0 }); // spike
        state.buf.push_back(Sample { time_ms: 3.0, value: 0.0 });
        state.buf.push_back(Sample { time_ms: 4.0, value: 0.0 });
        let retained = state.flush();
        // The spike at value=10 must be present.
        assert!(retained.contains(&10.0), "spike should be retained: {retained:?}");
    }

    #[test]
    fn rdp_endpoints_always_kept() {
        let samples: Vec<Sample> = (0..8)
            .map(|i| Sample { time_ms: i as f64, value: (i as f64).sin() })
            .collect();
        let indices = rdp_reduce(&samples, 0.01);
        assert_eq!(indices[0], 0);
        assert_eq!(*indices.last().unwrap(), samples.len() - 1);
    }
}
