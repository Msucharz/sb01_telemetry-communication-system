import structures

def test_mqttenum_types():
    assert structures.MQTTTypes.CONNECT == b'\x10'
    assert structures.MQTTTypes.CONNACK == b'\x20'
    assert structures.MQTTTypes.PUBLISH == b'\x30'

def test_message_encode():
    msg = structures.MQTTMsg(structures.MQTTTypes.CONNECT, None, None)
    encoded = msg.encode()
    print(encoded)
    assert encoded == b'\x10\x0e\x00\x04MQTT\x05\x02\x00\x00'
