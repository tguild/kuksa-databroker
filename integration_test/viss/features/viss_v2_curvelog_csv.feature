#
# Curvelog filter integration test using real trip data from the
# Eclipse SDV Fleet Management Blueprint benchmark (Spreckley/ETAS, 2024).
#
# The CSV file (signalsCovesaCvRecording.csv) was contributed by Ted Guild
# (tguild, Geotab) as PR #49 to eclipse-sdv-blueprints/fleet-management.
# It contains ~472 Vehicle.Speed samples at ~1 Hz from a neighbourhood
# delivery route in Waterloo, ON.
#
# The Geotab Fleet Management Data (FMD) spec recommends a curvelog error
# threshold of 3.8 km/h for Vehicle.Speed, matching the benchmark parameters.
#
# References:
#   Geotab curve library (MPL-2.0): https://github.com/Geotab/curve
#   Eclipse SDV Fleet Blueprint:    https://github.com/eclipse-sdv-blueprints/fleet-management
#   COVESA FMD signal parameters:   https://docs.google.com/spreadsheets/d/1FMtSLhJy1REgadlnSwAqPX7r57rqdLYyw4W7ZsWyg8E
#

Feature: VISS v2 Curvelog filter - FMD benchmark CSV replay

  Background:
    Given the VISS server is running
    Given the VISS client is connected via WebSocket
    Given the Provider connected via gRPC

  # Benchmark: replay the Waterloo trip CSV into a curvelog subscription.
  # The FMD-recommended 3.8 km/h epsilon for Vehicle.Speed should produce
  # at least 50% data reduction compared to the raw 1 Hz sample rate.
  @MustHave
  Scenario: Vehicle.Speed curvelog replay at FMD threshold produces significant reduction
    When I subscribe to "Vehicle.Speed" using a curvelog filter with maxerr 3.8 and bufsize 50
    Then I should receive a valid subscribe response
    When I feed "Vehicle.Speed" from CSV "signalsCovesaCvRecording.csv"
    Then the curvelog output count should be at least 50 percent fewer than the raw input count

  # Verify that a tight epsilon retains more points than the FMD threshold.
  @ShouldHave
  Scenario: Tighter maxerr retains more points than FMD threshold
    When I subscribe to "Vehicle.Speed" using a curvelog filter with maxerr 0.1 and bufsize 50
    Then I should receive a valid subscribe response
    When I feed "Vehicle.Speed" from CSV "signalsCovesaCvRecording.csv"
    Then the curvelog output count should be more than with maxerr 3.8

  # RemotiveLabs "Night drive to Luftkastellet" — 13,520 samples at 20ms (50Hz), 0-87 km/h.
  # Source: COVESA/cdsp IoTDB downsample example; VSS Vehicle.Speed; CC-BY 4.0 via RemotiveLabs.
  # At 50Hz the FMD 3.8 km/h threshold should still provide substantial data reduction.
  @MustHave
  Scenario: RemotiveLabs 50Hz drive replay at FMD threshold produces significant reduction
    When I subscribe to "Vehicle.Speed" using a curvelog filter with maxerr 3.8 and bufsize 100
    Then I should receive a valid subscribe response
    When I feed "Vehicle.Speed" from CSV "vehicleSpeedRemotiveLabs.csv"
    Then the curvelog output count should be at least 50 percent fewer than the raw input count

  @ShouldHave
  Scenario: RemotiveLabs 50Hz drive tighter maxerr retains more points than FMD threshold
    When I subscribe to "Vehicle.Speed" using a curvelog filter with maxerr 0.1 and bufsize 100
    Then I should receive a valid subscribe response
    When I feed "Vehicle.Speed" from CSV "vehicleSpeedRemotiveLabs.csv"
    Then the curvelog output count should be more than with maxerr 3.8
