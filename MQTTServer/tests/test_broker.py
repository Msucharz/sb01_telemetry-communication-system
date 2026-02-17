# ============================
#
#   structures.py Unit Tests
#
# ============================
from broker import MQTTBroker


def test_pid():
    test_broker = MQTTBroker(dry_run=True)
    pid1 = test_broker.get_packet_id()
    pid2 = test_broker.get_packet_id()
    test_broker.release_packet_id(pid1)
    pid3 = test_broker.get_packet_id()
    assert(pid1 == b'\xff\xff')
    assert(pid2 == b'\xff\xfe')
    assert(pid1 == pid3)

def test_topics():
    test_broker = MQTTBroker(dry_run=True)
    test_broker.create_topic("123")
    assert("123" in test_broker.topics.keys())
    test_broker.update_topic("abc", "test123")
    assert(test_broker.topics["abc"] == "test123")