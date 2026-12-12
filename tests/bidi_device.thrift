exception DeviceError {
    1: optional string message,
}

struct Measurement {
    1: required i32 channel,
    2: required double value,
    3: optional string label,
}

service DeviceService {
    Measurement read(1: i32 channel) throws (1: DeviceError err),
    i32 start(1: string session_id),
    void ping(),
    // Long-running callbacks used by the cancellation scenario.
    double slow_callback(1: i32 tag),
    double cleanup_callback(1: i32 tag),
}
