/**
 * @file example/simple/ordered_mpsc.cpp
 * @brief MagicRing 场景示例：Ordered MPSC 的跨 producer 全局顺序。
 * @details 适用场景：多个 producer 的事件必须按同一全局顺序消费，例如事件溯源、
 *          审计日志、需要确定性回放的状态变更。底层仍是通用 `Channel` 与 per-producer
 *          `MagicRing`，但预留时会分配全局序号，consumer 必须等待更早的序号发布后才能
 *          交付。
 *
 *          本示例让全局序号更晚的消息先 commit，验证 consumer 不会提前交付它，最终仍按
 *          1、2 的顺序返回。全局排序需要共享序号分配和归并点，吞吐通常低于 FIFO；
 *          只有业务确实需要跨 producer 全序时才选择 Ordered。
 */
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <iostream>
#include "salias/salias.hpp"
#include <string>
#include <utility>

int main() {
    salias::Config config;
    config.name = "salias-minimal-ordered-" + std::to_string(::getpid());
    config.num_producers = 2;

    auto created = salias::Channel<salias::Mode::OrderedMpsc>::create(config);
    if (!created) {
        return 1;
    }

    auto channel = std::move(created).value();
    auto first_publisher = channel.publisher();
    auto second_publisher = channel.publisher();
    auto subscriber = channel.subscriber();
    if (!first_publisher || !second_publisher || !subscriber) return 1;

    auto first = first_publisher->try_claim(sizeof(std::uint32_t));
    auto second = second_publisher->try_claim(sizeof(std::uint32_t));
    if (!first || !second) {
        return 2;
    }

    const std::uint32_t first_value = 1;
    const std::uint32_t second_value = 2;
    std::memcpy(first->payload().data(), &first_value, sizeof(first_value));
    std::memcpy(second->payload().data(), &second_value, sizeof(second_value));

    if (!second_publisher->commit(std::move(*second))) return 2;
    if (subscriber->try_recv()) {
        return 3;
    }

    if (!first_publisher->commit(std::move(*first))) return 2;
    for (const std::uint32_t expected : {first_value, second_value}) {
        auto message = subscriber->try_recv();
        if (!message) {
            return 4;
        }
        std::uint32_t received = 0;
        std::memcpy(&received, message->payload.data(), sizeof(received));
        subscriber->release(*message);
        if (received != expected) {
            return 5;
        }
    }

    std::cout << "Ordered received global sequence: 1, 2\n";
    return 0;
}
