exception StationError {
    1: optional string message,
}

struct CommissionReport {
    1: required string device_id,
    2: required list<double> samples,
    3: required i32 calibration_points,
}

service StationService {
    CommissionReport commission(1: string device_id)
        throws (1: StationError err),
    double calibrate(1: i32 point),
    string slow_echo(1: string text, 2: i32 delay_ms),
    string faulty(1: string text),
    string declared_failure(1: string text) throws (1: StationError err),
    // Long commission that fans out into two parallel device callbacks,
    // one of which nests another call back into the station. Used by the
    // revocation scenario.
    string long_commission(1: string device_id),
    void ping(),
}
