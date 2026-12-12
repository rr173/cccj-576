// Services implemented by the maintenance station process. The device calls
// these; the station also calls the device service back on the same socket.
exception StationError {
    1: optional string message,
}

struct CommissionReport {
    1: required string device_id,
    2: required list<double> samples,
}

service StationService {
    CommissionReport commission(1: string device_id)
        throws (1: StationError err),
    double calibrate(1: i32 point),
    string echo(1: string text),
    void ping(),
}
