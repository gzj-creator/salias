module;
#include "salias/salias.hpp"

export module salias;

// Re-export the core header API without changing its ABI or module ownership.
export namespace salias {
using ::salias::BadExpectedAccess;
using ::salias::BothBackpressurePolicy;
using ::salias::BothConfig;
using ::salias::BothDriveMode;
using ::salias::BridgeConfig;
using ::salias::BridgeDirection;
using ::salias::Channel;
using ::salias::ChannelBridge;
using ::salias::Config;
using ::salias::EndpointAddress;
using ::salias::Error;
using ::salias::FixedChannel;
using ::salias::FixedPublishClaim;
using ::salias::FixedPublisher;
using ::salias::FixedSubscriber;
using ::salias::FixedTopology;
using ::salias::HugePage;
using ::salias::IoWaitPolicy;
using ::salias::LatestChannel;
using ::salias::LatestPublishClaim;
using ::salias::LatestPublisher;
using ::salias::LatestSubscriber;
using ::salias::LatestTopology;
using ::salias::Message;
using ::salias::Mode;
using ::salias::OnExisting;
using ::salias::OpenMode;
using ::salias::Profile;
using ::salias::PublishClaim;
using ::salias::Publisher;
using ::salias::RawPayloadSchema;
using ::salias::Result;
using ::salias::Schema;
using ::salias::ShmLifetime;
using ::salias::ShmOptions;
using ::salias::ShmPermissions;
using ::salias::Subscriber;
using ::salias::Transport;
using ::salias::UdpConfig;
using ::salias::UdpFanout;
using ::salias::UdpTuningOptions;
using ::salias::Unexpected;
using ::salias::unexpected;
}  // namespace salias
