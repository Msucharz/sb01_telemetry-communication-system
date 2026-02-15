# ==============================================
#
#    config file, stores program configuration
#
# ===============================================

CONFIG = {
    "database": {
        "path": "db/",
        "raw_log_name": "communication_log.csv",
        "raw_log_max_lines": 1000,
    },
    "system": {
        "server_addr": "10.42.0.1",
        "server_socket_number": 7001,
        "server_tickrate": 100,
        "max_connections": 5,
        "max_queue_size": 100,
    },
}