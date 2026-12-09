package com.github.fppt.jedismock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;

import java.io.IOException;
import java.net.InetAddress;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LIST;

class TestSeededSampling {

    private RedisServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = RedisServer.newRedisServer(0, InetAddress.getLoopbackAddress());
        server.start();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.stop();
    }

    @Test
    void rejectsInvalidSRandMemberCounts() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c");

            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "members", "abc"))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
            assertThatThrownBy(() -> jedis.srandmember("members", Integer.MIN_VALUE))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
        }
    }

    @Test
    void rejectsMalformedSRandMemberRequestsWhenTheKeyIsMissing() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "missing", "abc"))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("not an integer");
            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "missing", Long.toString(Long.MIN_VALUE)))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "missing", "1", "extra"))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("syntax error");
        }
    }

    @Test
    void capsLargePositiveSRandMemberCountAtSetSize() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c");
            assertThat(jedis.sendCommand(Protocol.Command.SRANDMEMBER, "members", Long.toString(Long.MAX_VALUE)))
                    .asInstanceOf(LIST)
                    .hasSize(3);
        }
    }

    @Test
    void replaysSRandMemberAfterResettingTheServerSeed() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c", "d", "e");

            server.setRandom(new Random(42L));
            List<String> distinct = jedis.srandmember("members", 4);
            List<String> repeated = jedis.srandmember("members", -20);
            assertThat(distinct).hasSize(4);
            assertThat(repeated).hasSize(20);

            server.setRandom(new Random(42L));
            assertThat(jedis.srandmember("members", 4)).containsExactlyElementsOf(distinct);
            assertThat(jedis.srandmember("members", -20)).containsExactlyElementsOf(repeated);
        }
    }
}
