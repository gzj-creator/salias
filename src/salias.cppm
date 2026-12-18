module;
#include "salias/salias.hpp"

export module salias;

// Re-export the core header API without changing its ABI or module ownership.
export namespace salias {
using ::salias::Channel;
using ::salias::Config;
using ::salias::Error;
using ::salias::FixedChannel;
using ::salias::FixedPublishClaim;
using ::salias::FixedPublisher;
using ::salias::FixedSubscriber;
using ::salias::FixedTopology;
using ::salias::HugePage;
using ::salias::LatestChannel;
using ::salias::LatestPublishClaim;
using ::salias::LatestPublisher;
using ::salias::LatestSubscriber;
using ::salias::LatestTopology;
using ::salias::OpenMode;
using ::salias::Message;
using ::salias::Mode;
using ::salias::Profile;
using ::salias::PublishClaim;
using ::salias::Publisher;
using ::salias::RawPayloadSchema;
using ::salias::Result;
using ::salias::Schema;
using ::salias::Subscriber;
}  // namespace salias
