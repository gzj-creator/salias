// Keep a single spelling per operation, with all channels accepting a callable for poll.
#include "salias/salias.hpp"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

namespace {
using Raw = salias::Channel<salias::Mode::FifoMpsc>;
using Pub = salias::Publisher<salias::Mode::FifoMpsc>;
using Sub = salias::Subscriber<salias::Mode::FifoMpsc>;
using Schema = salias::Schema<std::uint64_t, 1, 1>;
using Fixed = salias::FixedChannel<salias::FixedTopology::Spsc, Schema, 8>;
using Many = salias::FixedChannel<salias::FixedTopology::Mpmc, Schema, 8>;

template <class P>
concept SendsBytes = requires(P& pub, std::span<const std::byte> bytes,
                              std::span<const std::span<const std::byte>> batch) {
    { pub.send(bytes) } -> std::same_as<salias::Result<void>>;
    { pub.send_batch(batch) } -> std::same_as<salias::Result<std::size_t>>;
};
template <class P>
concept HasOffer = requires(P& pub, std::span<const std::byte> bytes) { pub.offer(bytes); };
template <class S>
concept ContextPoll = requires(S& sub) {
    sub.poll(8u, [](const salias::Message&, void*) noexcept {}, nullptr);
};
template <class S>
concept ChecksLag = requires(S& sub) { sub.try_recv_checked(); };
template <class C>
concept IndexedPublisher = requires(C& c) { c.publisher(0); };
template <class C>
concept IndexedSubscriber = requires(C& c) { c.subscriber(0); };
template <class C>
concept DefaultEndpoints = requires(C& c) { c.publisher(); c.subscriber(); };

static_assert(SendsBytes<Pub> && !HasOffer<Pub>);
static_assert(!ContextPoll<Sub> && !ChecksLag<Sub>);
using LS = salias::LatestChannel<salias::LatestTopology::Spsc, Schema, 8>;
using LM = salias::LatestChannel<salias::LatestTopology::Mpsc, Schema, 8>;
using LF = salias::LatestChannel<salias::LatestTopology::Spmc, Schema, 8>;
using LB = salias::LatestChannel<salias::LatestTopology::Mpmc, Schema, 8>;
static_assert(DefaultEndpoints<LS> && DefaultEndpoints<LF>);
static_assert(!DefaultEndpoints<LM> && !DefaultEndpoints<LB>);
static_assert(IndexedPublisher<LM> && IndexedPublisher<LB>);
static_assert(!IndexedPublisher<LS> && !IndexedPublisher<LF>);
static_assert(!IndexedSubscriber<LM> && !IndexedSubscriber<LB>);
static_assert(!IndexedSubscriber<LS> && !IndexedSubscriber<LF>);
static_assert(DefaultEndpoints<Raw> && DefaultEndpoints<Fixed> && !DefaultEndpoints<Many>);
static_assert(!IndexedPublisher<Fixed> && !IndexedSubscriber<Fixed>);
static_assert(IndexedPublisher<Many> && IndexedSubscriber<Many>);
template <class C>
concept HasResultAlias = requires { typename C::CreateResult; };
static_assert(!HasResultAlias<Fixed>);
static_assert(!HasResultAlias<LB>);

template <class P, class Value>
concept CanSend = requires(P& pub, Value value) {
    { pub.send(value) } -> std::same_as<salias::Result<void>>;
};
using Typed = salias::Publisher<salias::Mode::FifoMpsc, Schema>;
static_assert(CanSend<Typed, std::uint64_t> && CanSend<Fixed::Publisher, std::uint64_t>);
static_assert(!CanSend<Typed, double> && !CanSend<Fixed::Publisher, double>);

template <class S>
concept SupportsLatest = requires(S& sub) {
    sub.lagged_messages();
    sub.skipped_messages();
    sub.skip_to_latest();
};
static_assert(!SupportsLatest<Sub> && !SupportsLatest<salias::Subscriber<salias::Mode::FifoMpsc, Schema>>);
static_assert(SupportsLatest<LS::Subscriber> && SupportsLatest<LM::Subscriber>);
static_assert(SupportsLatest<LF::Subscriber> && SupportsLatest<LB::Subscriber>);
static_assert(CanSend<LS::Publisher, std::uint64_t> && !CanSend<LS::Publisher, double>);
static_assert(DefaultEndpoints<salias::Channel<salias::Mode::FifoSpsc>>);
static_assert(DefaultEndpoints<salias::Channel<salias::Mode::FifoSpmc>>);

static_assert(requires(Raw& c, Pub& p, Sub& s, Fixed& fc, Fixed::Publisher& fp,
                       Fixed::Subscriber& fs, LS& lc, LS::Publisher& lp, LS::Subscriber& ls,
                       salias::ShmOptions opts) {
  { c.alive() } -> std::same_as<bool>;
  { p.alive() } -> std::same_as<bool>;
  { s.alive() } -> std::same_as<bool>;
  { s.recv_result() } -> std::same_as<salias::Result<salias::Message>>;
  { fc.alive() } -> std::same_as<bool>;
  { fp.alive() } -> std::same_as<bool>;
  { fs.alive() } -> std::same_as<bool>;
  { lc.alive() } -> std::same_as<bool>;
  { lp.alive() } -> std::same_as<bool>;
  { ls.alive() } -> std::same_as<bool>;
  { Fixed::create("x", salias::HugePage::None, opts) } -> std::same_as<salias::Result<Fixed>>;
  { LS::create("x", salias::HugePage::None, opts) } -> std::same_as<salias::Result<LS>>;
  { Raw::open_or_create({.name = "x", .shm_options = opts}) } -> std::same_as<salias::Result<Raw>>;
  { Fixed::open_or_create("x", salias::HugePage::None, opts) } -> std::same_as<salias::Result<Fixed>>;
  { LS::open_or_create("x", salias::HugePage::None, opts) } -> std::same_as<salias::Result<LS>>;
  { Raw::unlink("x") } -> std::same_as<salias::Result<void>>;
  { Fixed::unlink("x") } -> std::same_as<salias::Result<void>>;
  { LS::unlink("x") } -> std::same_as<salias::Result<void>>;
});
}  // namespace

int main() {}
