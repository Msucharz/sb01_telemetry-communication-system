CONFIG = {
    "experiments": [
            {
                "topic": "temperature_readings",
                "ipaddr": "192.168.1.17",
            },
            {
                "topic": "windspeed",
                "ipaddr": "192.168.1.21",
            },

        ],
    "database": {
        "path": "db/",
    },
    "system": {
        "server_addr": "127.0.0.1",
        "server_socket_number": 7001,
        "max_connections": 5,
        "max_queue_size": 100,
    },
}