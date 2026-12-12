package isel.cd.scheduler;

import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Arrays;
import static org.junit.jupiter.api.Assertions.*;

class ElectionPolicyTest {
    @Test
    void threeMembersHaveQuorumAndElectLexicographicallySmallest() {
        ElectionPolicy policy = new ElectionPolicy("s3");
        ElectionPolicy.Decision decision = policy.evaluate(List.of("s3", "s1", "s2"));

        assertTrue(decision.hasQuorum());
        assertEquals("s1", decision.leaderName());
        assertEquals(List.of("s1", "s2", "s3"), decision.members());
    }

    @Test
    void twoMembersStillHaveMajorityQuorum() {
        ElectionPolicy.Decision decision = new ElectionPolicy("s2")
                .evaluate(List.of("s2", "s1"));

        assertTrue(decision.hasQuorum());
        assertEquals("s1", decision.leaderName());
    }

    @Test
    void oneMemberDoesNotHaveQuorum() {
        ElectionPolicy.Decision decision = new ElectionPolicy("s1")
                .evaluate(List.of("s1"));

        assertFalse(decision.hasQuorum());
        assertEquals("s1", decision.leaderName());
    }

    @Test
    void emptyMembershipHasNoLeaderAndNoQuorum() {
        ElectionPolicy.Decision decision = new ElectionPolicy("s1").evaluate(List.of());

        assertFalse(decision.hasQuorum());
        assertNull(decision.leaderName());
        assertTrue(decision.members().isEmpty());
    }

    @Test
    void duplicateAndBlankNamesAreIgnored() {
        ElectionPolicy.Decision decision = new ElectionPolicy("s2")
                .evaluate(Arrays.asList("s2", "s1", "s1", " ", null));

        assertEquals(List.of("s1", "s2"), decision.members());
        assertTrue(decision.hasQuorum());
    }

    @Test
    void localReplicaIsMarkedAsNewJoinerOnlyOnce() {
        ElectionPolicy policy = new ElectionPolicy("s2");

        assertTrue(policy.evaluate(List.of("s1", "s2")).isNewJoiner());
        assertFalse(policy.evaluate(List.of("s1", "s2")).isNewJoiner());
        assertFalse(policy.evaluate(List.of("s1")).isNewJoiner());
        assertFalse(policy.evaluate(List.of("s1", "s2")).isNewJoiner());
    }

    @Test
    void spreadGroupNameIsExtracted() {
        assertEquals("s1", ElectionPolicy.extractReplicaName("#u1#s1"));
        assertEquals("s2", ElectionPolicy.extractReplicaName("#u2#s2"));
        assertEquals("01", ElectionPolicy.extractReplicaName("#s1#01"));
        assertEquals("s2", ElectionPolicy.extractReplicaName("s2"));
        assertNull(ElectionPolicy.extractReplicaName(null));
    }

    @Test
    void spreadPrivateGroupNameExtractsReplicaBeforeMachineName() {
        assertEquals("s1", ElectionPolicy.extractReplicaNameFromPrivateGroup("#s1#localhost"));
        assertEquals("s2", ElectionPolicy.extractReplicaNameFromPrivateGroup("#s2#localhost"));
        assertEquals("s3", ElectionPolicy.extractReplicaNameFromPrivateGroup("#s3#localhost"));
        assertEquals("s2", ElectionPolicy.extractReplicaNameFromPrivateGroup("s2"));
        assertNull(ElectionPolicy.extractReplicaNameFromPrivateGroup(null));
    }

    @Test
    void localReplicaNameMustNotBeBlank() {
        assertThrows(IllegalArgumentException.class, () -> new ElectionPolicy(" "));
    }
}
