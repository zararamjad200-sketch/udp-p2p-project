#include "../include/protocol.h"

namespace {
uint16_t compute_header_checksum16(const uint8_t* data, size_t len) {
    uint32_t sum = 0;
    for (size_t i = 0; i + 1 < len; i += 2) {
        uint16_t word = (static_cast<uint16_t>(data[i]) << 8) | static_cast<uint16_t>(data[i + 1]);
        sum += word;
        while (sum > 0xFFFFu) {
            sum = (sum & 0xFFFFu) + (sum >> 16);
        }
    }
    if (len % 2 == 1) {
        uint16_t word = static_cast<uint16_t>(data[len - 1]) << 8;
        sum += word;
        while (sum > 0xFFFFu) {
            sum = (sum & 0xFFFFu) + (sum >> 16);
        }
    }
    return static_cast<uint16_t>(~sum);
}
} // namespace

std::vector<uint8_t> serialize_binary_packet(
    MessageType type,
    uint32_t sender_id,
    uint32_t seq_num,
    const uint8_t* payload_data,
    uint32_t payload_len
) {
    PacketHeader net_hdr{};
    net_hdr.version = PROTOCOL_VERSION;
    net_hdr.msg_type = static_cast<uint8_t>(type);
    net_hdr.checksum = 0;
    net_hdr.sender_id = htonl(sender_id);
    net_hdr.seq_num = htonl(seq_num);
    net_hdr.payload_len = htonl(payload_len);

    std::vector<uint8_t> out(PACKET_HEADER_SIZE + static_cast<size_t>(payload_len));
    std::memcpy(out.data(), &net_hdr, PACKET_HEADER_SIZE);

    if (payload_len > 0 && payload_data != nullptr) {
        std::memcpy(out.data() + PACKET_HEADER_SIZE, payload_data, static_cast<size_t>(payload_len));
    }

    uint16_t csum = compute_header_checksum16(out.data(), PACKET_HEADER_SIZE);
    std::memcpy(out.data() + offsetof(PacketHeader, checksum), &csum, sizeof(csum));
    out[2] = static_cast<uint8_t>((csum >> 8) & 0xFFu);
    out[3] = static_cast<uint8_t>(csum & 0xFFu);

    return out;
}

std::vector<uint8_t> serialize_packet(
    MessageType type,
    uint32_t sender_id,
    uint32_t seq_num,
    const std::string& payload
) {
    const uint8_t* ptr = payload.empty()
        ? nullptr
        : reinterpret_cast<const uint8_t*>(payload.data());
    return serialize_binary_packet(
        type,
        sender_id,
        seq_num,
        ptr,
        static_cast<uint32_t>(payload.size())
    );
}

bool deserialize_header(
    const uint8_t* buffer,
    size_t buffer_size,
    PacketHeader& out_host_header
) {
    if (buffer == nullptr || buffer_size < PACKET_HEADER_SIZE) {
        return false;
    }

    uint16_t recv_csum = (static_cast<uint16_t>(buffer[2]) << 8) | static_cast<uint16_t>(buffer[3]);
    std::vector<uint8_t> verify_hdr(buffer, buffer + PACKET_HEADER_SIZE);
    verify_hdr[2] = 0;
    verify_hdr[3] = 0;
    if (compute_header_checksum16(verify_hdr.data(), PACKET_HEADER_SIZE) != recv_csum) {
        return false;
    }

    PacketHeader net_hdr{};
    std::memcpy(&net_hdr, buffer, PACKET_HEADER_SIZE);

    if (net_hdr.version != PROTOCOL_VERSION) {
        return false;
    }

    out_host_header.version = net_hdr.version;
    out_host_header.msg_type = net_hdr.msg_type;
    out_host_header.checksum = recv_csum;
    out_host_header.sender_id = ntohl(net_hdr.sender_id);
    out_host_header.seq_num = ntohl(net_hdr.seq_num);
    out_host_header.payload_len = ntohl(net_hdr.payload_len);

    if (PACKET_HEADER_SIZE + static_cast<size_t>(out_host_header.payload_len) > buffer_size) {
        return false;
    }

    return true;
}
