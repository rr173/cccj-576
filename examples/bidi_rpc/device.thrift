// Services implemented by the device process. The maintenance station calls
// these back over the device's single inbound TCP connection.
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
    double slow_callback(1: i32 tag),
    double cleanup_callback(1: i32 tag),
    void ping(),
}
