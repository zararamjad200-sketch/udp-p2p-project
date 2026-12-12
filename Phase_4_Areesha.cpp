#include "../include/chat_manager.h"

// PHASE 4

ChatManager::ChatManager(uint32_t self_id, int retry_timeout_ms, int max_retries)
    : self_id_(self_id),
      retry_timeout_ms_(retry_timeout_ms),
      max_retries_(max_retries) {}

uint64_t ChatManager::make_msg_key(uint32_t peer_id, uint32_t seq_num) {
    return (static_cast<uint64_t>(peer_id) << 32) | static_cast<uint64_t>(seq_num);
}

uint32_t ChatManager::next_outgoing_seq() {
    return next_seq_++;
}

void ChatManager::track_outgoing_message(
    uint32_t target_peer_id,
    const std::string& target_ip,
    uint16_t target_port,
    uint32_t seq_num,
    const std::string& payload
) {
    PendingChatMessage msg;
    msg.target_peer_id = target_peer_id;
    msg.target_ip = target_ip;
    msg.target_port = target_port;
    msg.seq_num = seq_num;
    msg.payload = payload;
    msg.last_sent = std::chrono::steady_clock::now();
    msg.retries_used = 0;

    pending_acks_[make_msg_key(target_peer_id, seq_num)] = msg;
}

void ChatManager::handle_ack(uint32_t from_peer_id, uint32_t ack_seq_num) {
    pending_acks_.erase(make_msg_key(from_peer_id, ack_seq_num));
}

std::vector<std::pair<uint32_t, std::string>> ChatManager::handle_incoming_chat(
    uint32_t sender_id,
    const std::string& sender_ip,
    uint16_t sender_port,
    uint32_t seq_num,
    const std::string& text
) {
    std::vector<std::pair<uint32_t, std::string>> deliverable;

    // Always queue an ACK so the sender stops retrying this packet
    OutboundAck ack;
    ack.target_peer_id = sender_id;
    ack.target_ip = sender_ip;
    ack.target_port = sender_port;
    ack.ack_seq_num = seq_num;
    outbound_acks_.push_back(ack);

    if (sender_id == self_id_ || seq_num == 0) {
        return deliverable;
    }

    SenderOrderState& state = sender_states_[sender_id];

    // Drop duplicate packets (already delivered or already buffered)
    if (state.delivered_seqs.count(seq_num) > 0 || state.reorder_buffer.count(seq_num) > 0) {
        return deliverable;
    }

    if (seq_num == state.expected_seq) {
        deliverable.push_back({sender_id, text});
        state.delivered_seqs.insert(seq_num);
        state.expected_seq++;

        // Flush any buffered subsequent messages that are now contiguous
        while (true) {
            auto buf_it = state.reorder_buffer.find(state.expected_seq);
            if (buf_it == state.reorder_buffer.end()) {
                break;
            }
            deliverable.push_back({sender_id, buf_it->second});
            state.delivered_seqs.insert(buf_it->first);
            state.reorder_buffer.erase(buf_it);
            state.expected_seq++;
        }
    } else if (seq_num > state.expected_seq) {
        // Out-of-order packet: hold until earlier sequence numbers arrive
        state.reorder_buffer[seq_num] = text;
    }

    return deliverable;
}

std::vector<PendingChatMessage> ChatManager::collect_retries() {
    std::vector<PendingChatMessage> to_retry;
    std::vector<uint64_t> expired_keys;
    auto now = std::chrono::steady_clock::now();

    for (auto& kv : pending_acks_) {
        PendingChatMessage& msg = kv.second;
        auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - msg.last_sent).count();
        if (elapsed_ms >= retry_timeout_ms_) {
            if (msg.retries_used < max_retries_) {
                msg.retries_used++;
                msg.last_sent = now;
                to_retry.push_back(msg);
            } else {
                expired_keys.push_back(kv.first);
            }
        }
    }

    for (uint64_t key : expired_keys) {
        pending_acks_.erase(key);
    }

    return to_retry;
}

std::vector<OutboundAck> ChatManager::pop_outbound_acks() {
    std::vector<OutboundAck> result;
    result.swap(outbound_acks_);
    return result;
}

void ChatManager::drop_pending_for_peer(uint32_t peer_id) {
    for (auto it = pending_acks_.begin(); it != pending_acks_.end(); ) {
        if (it->second.target_peer_id == peer_id) {
            it = pending_acks_.erase(it);
        } else {
            ++it;
        }
    }
}
