# ============================
#
#   structures.py Unit Tests
#
# ============================
import structures

def test_message_encode():
    msg = structures.MQTTMsg(structures.MQTTTypes.CONNECT, None, None)
    encoded = msg.encode()
    print(encoded)
    assert encoded == b'\x10\x0a\x00\x04MQTT\x05\x02\x00\x00'

def test_message_decode():
    decoded_msg = structures.MQTTMsg.decode(b'\x10\x0a\x00\x04MQTT\x05\x02\x00\x00')
    assert (decoded_msg.type == structures.MQTTTypes.CONNECT)
    assert (decoded_msg.topic is None)
    assert (decoded_msg.data is None)

def test_encode_decode_symmetric():
    msg_CONNECT = structures.MQTTMsg(structures.MQTTTypes.CONNECT, None, None)
    msg_CONNACK = structures.MQTTMsg(structures.MQTTTypes.CONNACK, None, None)
    msg_PUBLISH = structures.MQTTMsg(structures.MQTTTypes.PUBLISH, None, b'\xaa\xbb', "test", b'abcd')
    msg_PUBACK  = structures.MQTTMsg(structures.MQTTTypes.PUBACK, None, b'\xaa\xbb')
    msg_SUBSCRIBE = structures.MQTTMsg(structures.MQTTTypes.SUBSCRIBE, None, b'\xaa\xbb', 'test')
    msg_SUBACK  = structures.MQTTMsg(structures.MQTTTypes.SUBACK, None, b'\xaa\xbb')
    msg_UNSUBSCRIBE = structures.MQTTMsg(structures.MQTTTypes.UNSUBSCRIBE, None, b'\xaa\xbb', 'test')
    msg_UNSUBACK = structures.MQTTMsg(structures.MQTTTypes.UNSUBACK, None, b'\xaa\xbb')
    msg_PINGREQ = structures.MQTTMsg(structures.MQTTTypes.PINGREQ, None, None)
    msg_PINGRESP = structures.MQTTMsg(structures.MQTTTypes.PINGRESP, None, None)
    msg_DISCONNECT = structures.MQTTMsg(structures.MQTTTypes.DISCONNECT, None, None)
    msg_AUTH = structures.MQTTMsg(structures.MQTTTypes.AUTH, None, None)

    test_messages = [msg_CONNECT, msg_CONNACK, msg_PUBLISH, msg_PUBACK, msg_SUBSCRIBE, msg_SUBACK, msg_UNSUBSCRIBE, msg_UNSUBACK, msg_PINGREQ, msg_PINGRESP, msg_DISCONNECT, msg_AUTH]
    for msg in test_messages:
        print(f"testing message {msg.type=}")
        new_msg = structures.MQTTMsg.decode(msg.encode())
        assert (new_msg.type == msg.type)
        assert (new_msg.packet_id == msg.packet_id)
        assert (new_msg.topic == msg.topic)
        assert (new_msg.data == msg.data)