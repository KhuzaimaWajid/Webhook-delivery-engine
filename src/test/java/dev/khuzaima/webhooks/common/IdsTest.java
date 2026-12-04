package dev.khuzaima.webhooks.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class IdsTest {

    @Test
    void producesVersion7UuidsWithTheIetfVariant() {
        UUID id = Ids.newId();

        assertEquals(7, id.version());
        assertEquals(2, id.variant());
    }

    @Test
    void storesTheCreationTimeInTheFirst48Bits() {
        long millis = 1_764_806_400_123L;

        UUID id = Ids.newId(millis);

        assertEquals(millis, Ids.timestampMillis(id));
        assertEquals(7, id.version());
    }

    @Test
    void idsFromLaterMillisecondsSortAfterEarlierOnes() {
        UUID earlier = Ids.newId(1_000_000L);
        UUID later = Ids.newId(1_000_001L);

        assertTrue(earlier.toString().compareTo(later.toString()) < 0);
    }

    @Test
    void doesNotRepeat() {
        Set<UUID> ids = new HashSet<>();
        for (int i = 0; i < 100_000; i++) {
            ids.add(Ids.newId());
        }

        assertEquals(100_000, ids.size());
    }

    @Test
    void rejectsNonVersion7UuidsWhenReadingTheTimestamp() {
        assertThrows(IllegalArgumentException.class, () -> Ids.timestampMillis(UUID.randomUUID()));
    }
}
