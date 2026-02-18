#ifndef MQTT_CONFIG_H
#define MQTT_CONFIG_H
// Config file for MQTT client
// defines certain required system-specific functions and client constants

// user adjustable constants
#define MAX_TOPIC_LENGTH 64
#define MAX_PAYLOAD_SIZE 64
#define MAX_UNIQUE_PACKET_IDS 64
#define MAX_ENCODED_MQTTMSG_SIZE (sizeof(MQTTMsg) + 2)
// return codes

#define OK 0
/* message does not conform to MQTT standard*/
#define MALFORMED_MQTT_MESSAGE 1
/* non-MQTT-related error */
#define MISC_ERROR -1
/* ran out of pIDs with noWait enabled */
#define NO_PIDS_LEFT -2
#define UNSUPPORTED_MESSAGE_TYPE 2
#define UNSUPPORTED_QOS 3
#define UNSUPPORTED_CF 4
#define UNSUPPORTED_PROTOCOL_VERSION 5
#define UNSUPPORTED_REASON_CODE 6
#define BUFFER_OVERFLOW_ERROR 7

#endif