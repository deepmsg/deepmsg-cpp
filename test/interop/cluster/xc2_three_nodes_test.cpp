// C6a: three nodes elect, commit, and survive the loss of one follower. The
// rig (three `deepmsg-cluster-node --embedded-driver` processes, three C++
// echo containers, one Java client driver) is `fixture/three_node_rig.h`.

#include <gtest/gtest.h>

#include "fixture/three_node_rig.h"

namespace
{

using namespace axc::interop;

class Xc2ThreeNodesTest : public ThreeNodeRig
{
protected:
    void SetUp() override
    {
        ThreeNodeRig::SetUp();

        // The benchmark's consensus channel is 64k (`cell.properties`:
        // `consensus=aeron:udp?term-length=64k|...`). The rig's default term
        // buffer is large enough that a dropped commit-position claim never
        // shows, which is the path this test now guards: a transient claim
        // failure must not be counted as `Cluster Errors`.
        for (int i = 0; i < node_count_; ++i)
        {
            node_property_overrides_[i]["aeron.cluster.consensus.channel"] =
                "aeron:udp?term-length=64k|alias=consensus";
        }
    }
};

TEST_F(Xc2ThreeNodesTest, theClusterElectsCommitsAndSurvivesAFollowerLoss)
{
    for (int round = 0; round < rounds_to_run(); ++round)
    {
        ASSERT_NO_FATAL_FAILURE(run_round(round)) << "round " << round;
    }
}

}  // namespace
