package com.distributed.scheduler;

import com.distributed.scheduler.task.CronExpressionParser;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class CronExpressionParserTest {

    @Test
    public void testSimpleCronExpression() {
        String cron = "0 * * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        assertTrue(parser.isValid());

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertTrue(next.isAfter(now));

        System.out.println("Now: " + now);
        System.out.println("Next: " + next);
    }

    @Test
    public void testEverySecond() {
        String cron = "* * * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        List<LocalDateTime> times = parser.getNextFireTimes(now, 5);

        assertEquals(5, times.size());
        for (int i = 0; i < times.size() - 1; i++) {
            long diff = java.time.Duration.between(times.get(i), times.get(i + 1)).getSeconds();
            assertEquals(1, diff);
        }
    }

    @Test
    public void testEveryFiveMinutes() {
        String cron = "0 */5 * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertTrue(next.getMinute() % 5 == 0);
    }

    @Test
    public void testDailyAtSpecificTime() {
        String cron = "0 30 8 * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertEquals(30, next.getMinute());
        assertEquals(8, next.getHour());
    }

    @Test
    public void testWeekdayOnly() {
        String cron = "0 0 9 ? * MON-FRI";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertEquals(0, next.getMinute());
        assertEquals(9, next.getHour());

        int dayOfWeek = next.getDayOfWeek().getValue();
        assertTrue(dayOfWeek >= 1 && dayOfWeek <= 5, "Should be weekday, but was: " + dayOfWeek);
    }

    @Test
    public void testLastDayOfMonth() {
        String cron = "0 0 23 L * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertEquals(0, next.getMinute());
        assertEquals(23, next.getHour());

        int lastDayOfMonth = next.getMonth().length(next.toLocalDate().isLeapYear());
        assertEquals(lastDayOfMonth, next.getDayOfMonth());
    }

    @Test
    public void testNthWeekdayOfMonth() {
        String cron = "0 0 12 ? * 2#2";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertEquals(0, next.getMinute());
        assertEquals(12, next.getHour());
        assertEquals(2, next.getDayOfWeek().getValue());

        int weekOfMonth = (next.getDayOfMonth() - 1) / 7 + 1;
        assertEquals(2, weekOfMonth);
    }

    @Test
    public void testRangeExpression() {
        String cron = "0 10-20 * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertTrue(next.getMinute() >= 10 && next.getMinute() <= 20,
                "Minute should be between 10 and 20, but was: " + next.getMinute());
    }

    @Test
    public void testMultipleValues() {
        String cron = "0 5,15,25 * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        int minute = next.getMinute();
        assertTrue(minute == 5 || minute == 15 || minute == 25,
                "Minute should be 5, 15, or 25, but was: " + minute);
    }

    @Test
    public void testIncrementExpression() {
        String cron = "0 */15 * * * ?";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.now();
        List<LocalDateTime> times = parser.getNextFireTimes(now, 3);

        assertEquals(3, times.size());
        for (LocalDateTime time : times) {
            assertTrue(time.getMinute() % 15 == 0,
                    "Minute should be multiple of 15, but was: " + time.getMinute());
        }
    }

    @Test
    public void testInvalidCronExpression() {
        assertThrows(IllegalArgumentException.class, () -> {
            new CronExpressionParser("invalid cron");
        });

        assertThrows(IllegalArgumentException.class, () -> {
            new CronExpressionParser("* * * * *");
        });

        assertThrows(IllegalArgumentException.class, () -> {
            new CronExpressionParser("* * * * ?");
        });
    }

    @Test
    public void testIsValidExpression() {
        assertTrue(CronExpressionParser.isValidExpression("0 * * * * ?"));
        assertTrue(CronExpressionParser.isValidExpression("0 0 12 * * ?"));
        assertTrue(CronExpressionParser.isValidExpression("*/5 * * * * ?"));
        assertFalse(CronExpressionParser.isValidExpression("invalid"));
        assertFalse(CronExpressionParser.isValidExpression(""));
        assertFalse(CronExpressionParser.isValidExpression(null));
    }

    @Test
    public void testYearField() {
        String cron = "0 0 12 1 1 ? 2025-2027";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.of(2025, 6, 15, 10, 0);
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertTrue(next.getYear() >= 2025 && next.getYear() <= 2027,
                "Year should be between 2025 and 2027, but was: " + next.getYear());
        assertEquals(1, next.getDayOfMonth());
        assertEquals(1, next.getMonthValue());
    }

    @Test
    public void testComplexCronExpression() {
        String cron = "0 30 9-17 * * MON-FRI";
        CronExpressionParser parser = new CronExpressionParser(cron);

        LocalDateTime now = LocalDateTime.of(2024, 6, 14, 8, 0);
        LocalDateTime next = parser.getNextFireTime(now);

        assertNotNull(next);
        assertEquals(0, next.getSecond());
        assertEquals(30, next.getMinute());
        assertTrue(next.getHour() >= 9 && next.getHour() <= 17,
                "Hour should be between 9 and 17, but was: " + next.getHour());

        int dayOfWeek = next.getDayOfWeek().getValue();
        assertTrue(dayOfWeek >= 1 && dayOfWeek <= 5,
                "Should be weekday, but was: " + dayOfWeek);
    }
}
