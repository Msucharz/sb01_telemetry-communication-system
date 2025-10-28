#include <sys/socket.h>
#include <string>
#include <map>

class MQTTMsg {
    public:
        MQTTMsg(std::string type, std::string topic, std::string data);
        ~MQTTMsg() = default;
        const char* pack() const;
        static MQTTMsg unpack(const char* raw_msg);
    private:
        std::string type;
        std::string topic;
        std::string data;
};

class Connection {
    public:
        Connection();
        virtual ~Connection();
    protected:
        void connect(std::string address, int port);
        void disconnect();
        void send(const MQTTMsg& msg);
        MQTTMsg receive(bool blocking = true);
    private:
        // there will be sockets here

};

class Publisher : public Connection {
    public:
        Publisher();
        ~Publisher() override = default;
        void publish(const std::string& topic, const std::string& data);
};

class Subscriber : public Connection {
    public:
        Subscriber();
        ~Subscriber() override = default;
        void subscribe(const std::string& topic);
        MQTTMsg wait_for_message();
        void unsubscribe(const std::string& topic);
        bool ping();
        void set_message_callback(int (*callback)(const MQTTMsg&));
};