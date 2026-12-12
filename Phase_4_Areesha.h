#ifndef CHAT_MANAGER_H
#define CHAT_MANAGER_H

#include <cstdint>
#include <string>
#include <vector>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <chrono>

// PHASE 4

struct PendingChatMessage {
    uint32_t target_peer_id = 0;
    std::string target_ip;
    uint16_t target_port = 0;
    uint32_t seq_num = 0;
    std::string payload;
    std::chrono::steady_clock::time_point last_sent;
    int retries_used = 0;
}; 

struct OutboundAck {
    uint32_t target_peer_id = 0;
    std::string target_ip;
    uint16_t target_port = 0;
    uint32_t ack_seq_num = 0;
};

class ChatManager {
public:
    ChatManager(
        uint32_t self_id,
        int retry_timeout_ms = 500,
        int max_retries = 5
    );

    // Allocates next outgoing sequence number for a group chat message
    uint32_t next_outgoing_seq();

    // Registers an outgoing chat message sent to a specific peer so it can be ACK-tracked/retried
    void track_outgoing_message(
        uint32_t target_peer_id,
        const std::string& target_ip,
        uint16_t target_port,
        uint32_t seq_num,
        const std::string& payload
    );

    // Processes an incoming ACK from a peer for a given sequence number
    void handle_ack(uint32_t from_peer_id, uint32_t ack_seq_num);

    // Processes an incoming CHAT packet from sender_id; queues an ACK and returns
    // any contiguous in-order messages (sender_id, seq_num, text) ready for display
    std::vector<std::pair<uint32_t, std::string>> handle_incoming_chat(
        uint32_t sender_id,
        const std::string& sender_ip,
        uint16_t sender_port,
        uint32_t seq_num,
        const std::string& text
    );

    // Collects messages whose ACK timed out and need retransmission
    std::vector<PendingChatMessage> collect_retries();

    // Pops queued ACKs that need to be transmitted over UDP
    std::vector<OutboundAck> pop_outbound_acks();

    // Removes unacknowledged messages aimed at a peer that left/crashed
    void drop_pending_for_peer(uint32_t peer_id);

private:
    struct Sender OrderState {
        uint32_t expected_seq = 1;
        std::unordered_set<uint32_t> delivered_seqs;
        std::map<uint32_t, std::string> reorder_buffer;
    };

    uint32_t self_id_;
    uint32_t next_seq_ = 1;
    int retry_timeout_ms_;
    int max_retries_;

    // Key: (target_peer_id << 32) | seq_num
    std::unordered_map<uint64_t, PendingChatMessage> pending_acks_;
    std::unordered_map<uint32_t, SenderOrderState> sender_states_;
    std::vector<OutboundAck> outbound_acks_;

    static uint64_t make_msg_key(uint32_t peer_id, uint32_t seq_num);
};

#endif // CHAT_MANAGER_H
