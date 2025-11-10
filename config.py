# ==============================================
#
#    config file, stores program configuration
#
# ===============================================

CONFIG = {
    "database": {
        "path": "db/",
    },
    "system": {
        "server_addr": "127.0.0.1",
        "server_socket_number": 7001,
        "server_tickrate": 0.2,
        "max_connections": 5,
        "max_queue_size": 100,
        "MQTT_accepted_message_types": ["CONNECT", "CONNACK", "SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PUBLISH", "PUBACK", "DISCONNECT", "PINGREQ", "PINGRESP", "INCORR"]
    },
}