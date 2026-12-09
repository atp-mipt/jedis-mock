package com.github.fppt.jedismock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.resps.Tuple;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRandomCommands {
    private RedisServer server;
    private Jedis jedis;

    @BeforeEach
    void startServer() throws IOException {
        server = RedisServer.newRedisServer(0, InetAddress.getLoopbackAddress());
        server.setClock(Clock.fixed(Instant.ofEpochSecond(1), ZoneOffset.UTC));
        server.start();
        jedis = new Jedis(server.getHost(), server.getBindPort());
    }

    @AfterEach
    void stopServer() throws IOException {
        jedis.close();
        server.stop();
    }

    @Test
    void samplesHashFieldsWithAndWithoutValues() {
        Map<String, String> fields = Map.of("a", "one", "b", "two");
        jedis.hset("hash", fields);

        assertThat(jedis.hrandfield("hash")).isIn(fields.keySet());
        assertThat(jedis.hrandfield("hash", 0)).isEmpty();
        assertThat(jedis.hrandfield("hash", Long.MAX_VALUE)).containsExactlyInAnyOrder("a", "b");
        assertThat(jedis.hrandfieldWithValues("hash", 3)).containsExactlyInAnyOrderElementsOf(fields.entrySet());
        assertThat(jedis.hrandfieldWithValues("hash", -5)).hasSize(5).allMatch(fields.entrySet()::contains);

        jedis.hpexpire("hash", 100, "b");
        advanceClock();
        assertThat(jedis.hrandfield("hash", -3)).containsExactly("a", "a", "a");
    }

    @Test
    void samplesSortedSetMembersWithAndWithoutScores() {
        jedis.zadd("sorted", Map.of("a", 1.5, "b", Double.POSITIVE_INFINITY));
        Tuple a = new Tuple("a", 1.5);
        Tuple b = new Tuple("b", Double.POSITIVE_INFINITY);

        assertThat(jedis.zrandmember("sorted")).isIn("a", "b");
        assertThat(jedis.zrandmember("sorted", 0)).isEmpty();
        assertThat(jedis.zrandmember("sorted", 3)).containsExactlyInAnyOrder("a", "b");
        assertThat(jedis.zrandmemberWithScores("sorted", 3)).containsExactlyInAnyOrder(a, b);
        assertThat(jedis.zrandmemberWithScores("sorted", -5)).hasSize(5)
                .allMatch(member -> member.equals(a) || member.equals(b));
    }

    @Test
    void returnsNullOrEmptyArrayForMissingCollections() {
        assertThat(jedis.hrandfield("missing")).isNull();
        assertThat(jedis.hrandfieldWithValues("missing", 2)).isEmpty();
        assertThat(jedis.zrandmember("missing")).isNull();
        assertThat(jedis.zrandmemberWithScores("missing", -2)).isEmpty();
    }

    @Test
    void rejectsInvalidArgumentsAndWrongTypes() {
        jedis.set("string", "value");
        for (Protocol.Command command : List.of(Protocol.Command.HRANDFIELD, Protocol.Command.ZRANDMEMBER)) {
            assertThatThrownBy(() -> jedis.sendCommand(command, "missing", "abc"))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("not an integer");
            assertThatThrownBy(() -> jedis.sendCommand(command, "missing", "1", "UNKNOWN"))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("syntax error");
            assertThatThrownBy(() -> jedis.sendCommand(command, "missing", Long.toString(Long.MIN_VALUE)))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
            assertThatThrownBy(() -> jedis.sendCommand(command, "string", "0"))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("WRONGTYPE");
        }
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.RANDOMKEY, "unexpected"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("wrong number of arguments");
    }

    @Test
    void samplesOnlyLiveKeysInTheSelectedDatabase() {
        jedis.set("other-database", "value");
        jedis.select(1);
        assertThat(jedis.randomKey()).isNull();

        jedis.set("live", "value");
        jedis.psetex("expired", 100, "value");
        jedis.hset("expired-hash", "field", "value");
        jedis.hpexpire("expired-hash", 100, "field");
        advanceClock();

        assertThat(jedis.randomKey()).isEqualTo("live");
        jedis.del("live");
        assertThat(jedis.randomKey()).isNull();
    }

    @Test
    void replaysAllThreeCommandsWithTheServerSeed() {
        jedis.hset("hash", Map.of("a", "one", "b", "two"));
        jedis.zadd("sorted", Map.of("x", 1.0, "y", 2.0));
        jedis.set("string", "value");
        long seed = 42L;

        server.setRandom(new Random(seed));
        var fields = jedis.hrandfieldWithValues("hash", -5);
        var members = jedis.zrandmemberWithScores("sorted", -5);
        String key = jedis.randomKey();

        server.setRandom(new Random(seed));
        assertThat(jedis.hrandfieldWithValues("hash", -5)).containsExactlyElementsOf(fields);
        assertThat(jedis.zrandmemberWithScores("sorted", -5)).containsExactlyElementsOf(members);
        assertThat(jedis.randomKey()).isEqualTo(key);
    }

    private void advanceClock() {
        server.setClock(Clock.offset(server.getClock(), Duration.ofSeconds(2)));
    }
}
