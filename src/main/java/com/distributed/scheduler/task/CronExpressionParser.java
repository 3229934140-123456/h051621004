package com.distributed.scheduler.task;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.Month;
import java.time.temporal.ChronoField;
import java.util.*;

@Slf4j
public class CronExpressionParser {

    private static final int SECOND = 0;
    private static final int MINUTE = 1;
    private static final int HOUR = 2;
    private static final int DAY_OF_MONTH = 3;
    private static final int MONTH = 4;
    private static final int DAY_OF_WEEK = 5;
    private static final int YEAR = 6;

    private static final int[] MIN_VALUES = {0, 0, 0, 1, 1, 1, 1970};
    private static final int[] MAX_VALUES = {59, 59, 23, 31, 12, 7, 2099};
    private static final String[] FIELD_NAMES = {"Second", "Minute", "Hour", "DayOfMonth", "Month", "DayOfWeek", "Year"};

    private final String cronExpression;
    @Getter
    private final String[] fields;

    private final BitSet secondSet = new BitSet(60);
    private final BitSet minuteSet = new BitSet(60);
    private final BitSet hourSet = new BitSet(24);
    private final BitSet dayOfMonthSet = new BitSet(32);
    private final BitSet monthSet = new BitSet(13);
    private final BitSet dayOfWeekSet = new BitSet(8);
    private final BitSet yearSet = new BitSet(130);

    private boolean dayOfMonthSpecified = true;
    private boolean dayOfWeekSpecified = true;

    public CronExpressionParser(String cronExpression) {
        this.cronExpression = cronExpression;
        this.fields = parseExpression(cronExpression);
        buildFieldSets();
    }

    private String[] parseExpression(String expression) {
        if (expression == null || expression.trim().isEmpty()) {
            throw new IllegalArgumentException("Cron expression cannot be empty");
        }

        String[] parts = expression.trim().split("\\s+");
        if (parts.length != 6 && parts.length != 7) {
            throw new IllegalArgumentException("Cron expression must have 6 or 7 fields, but has " + parts.length);
        }

        String[] result = new String[7];
        System.arraycopy(parts, 0, result, 0, parts.length);
        if (parts.length == 6) {
            result[YEAR] = "*";
        }

        return result;
    }

    private void buildFieldSets() {
        parseField(fields[SECOND], secondSet, SECOND);
        parseField(fields[MINUTE], minuteSet, MINUTE);
        parseField(fields[HOUR], hourSet, HOUR);
        parseField(fields[DAY_OF_MONTH], dayOfMonthSet, DAY_OF_MONTH);
        parseField(fields[MONTH], monthSet, MONTH);
        parseField(fields[DAY_OF_WEEK], dayOfWeekSet, DAY_OF_WEEK);
        parseField(fields[YEAR], yearSet, YEAR);

        dayOfMonthSpecified = !fields[DAY_OF_MONTH].equals("?");
        dayOfWeekSpecified = !fields[DAY_OF_WEEK].equals("?");

        if (dayOfMonthSpecified && dayOfWeekSpecified) {
            log.warn("Both day-of-month and day-of-week are specified, will use AND logic");
        }
    }

    private void parseField(String field, BitSet bits, int fieldIndex) {
        if (field.equals("*") || field.equals("?")) {
            if (fieldIndex == DAY_OF_WEEK) {
                bits.set(1, 8);
            } else {
                bits.set(MIN_VALUES[fieldIndex], MAX_VALUES[fieldIndex] + 1);
            }
            return;
        }

        String[] parts = field.split(",");
        for (String part : parts) {
            if (part.contains("/")) {
                parseIncrement(part, bits, fieldIndex);
            } else if (part.contains("-")) {
                parseRange(part, bits, fieldIndex);
            } else if (part.equals("L") || part.equals("l")) {
                parseLastDay(bits, fieldIndex);
            } else if (part.endsWith("L") || part.endsWith("l")) {
                parseLastWeekday(part, bits, fieldIndex);
            } else if (part.contains("W") || part.contains("w")) {
                parseWeekday(part, bits, fieldIndex);
            } else if (part.contains("#")) {
                parseNthWeekday(part, bits, fieldIndex);
            } else {
                int value = parseInt(part, fieldIndex);
                if (fieldIndex == DAY_OF_WEEK) {
                    value = convertDayOfWeek(value);
                }
                validateValue(value, fieldIndex);
                bits.set(value);
            }
        }
    }

    private void parseIncrement(String part, BitSet bits, int fieldIndex) {
        String[] incParts = part.split("/");
        String range = incParts[0];
        int increment = parseInt(incParts[1], fieldIndex);

        int start, end;
        if (range.equals("*")) {
            start = MIN_VALUES[fieldIndex];
            end = MAX_VALUES[fieldIndex];
        } else if (range.contains("-")) {
            String[] rangeParts = range.split("-");
            start = parseInt(rangeParts[0], fieldIndex);
            end = parseInt(rangeParts[1], fieldIndex);
        } else {
            start = parseInt(range, fieldIndex);
            end = MAX_VALUES[fieldIndex];
        }

        if (fieldIndex == DAY_OF_WEEK) {
            start = convertDayOfWeek(start);
            end = convertDayOfWeek(end);
        }

        validateValue(start, fieldIndex);
        validateValue(end, fieldIndex);

        for (int i = start; i <= end; i += increment) {
            bits.set(i);
        }
    }

    private void parseRange(String part, BitSet bits, int fieldIndex) {
        String[] rangeParts = part.split("-");
        int start = parseInt(rangeParts[0], fieldIndex);
        int end = parseInt(rangeParts[1], fieldIndex);

        if (fieldIndex == DAY_OF_WEEK) {
            start = convertDayOfWeek(start);
            end = convertDayOfWeek(end);
        }

        validateValue(start, fieldIndex);
        validateValue(end, fieldIndex);

        if (start <= end) {
            bits.set(start, end + 1);
        } else {
            bits.set(start, MAX_VALUES[fieldIndex] + 1);
            bits.set(MIN_VALUES[fieldIndex], end + 1);
        }
    }

    private void parseLastDay(BitSet bits, int fieldIndex) {
        if (fieldIndex == DAY_OF_MONTH) {
            bits.set(32);
        } else if (fieldIndex == DAY_OF_WEEK) {
            bits.set(8);
        }
    }

    private void parseLastWeekday(String part, BitSet bits, int fieldIndex) {
        if (fieldIndex == DAY_OF_WEEK) {
            int day = parseInt(part.substring(0, part.length() - 1), fieldIndex);
            day = convertDayOfWeek(day);
            bits.set(day + 16);
        }
    }

    private void parseWeekday(String part, BitSet bits, int fieldIndex) {
        if (fieldIndex == DAY_OF_MONTH) {
            int day = parseInt(part.substring(0, part.length() - 1), fieldIndex);
            bits.set(day + 32);
        }
    }

    private void parseNthWeekday(String part, BitSet bits, int fieldIndex) {
        if (fieldIndex == DAY_OF_WEEK) {
            String[] parts = part.split("#");
            int day = parseInt(parts[0], fieldIndex);
            int nth = parseInt(parts[1], fieldIndex);
            day = convertDayOfWeek(day);
            int encoded = day + (nth << 4);
            bits.set(encoded);
        }
    }

    private int convertDayOfWeek(int day) {
        if (day == 0 || day == 7) return 7;
        return day;
    }

    private int parseInt(String value, int fieldIndex) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + FIELD_NAMES[fieldIndex] + " value: " + value);
        }
    }

    private void validateValue(int value, int fieldIndex) {
        if (value < MIN_VALUES[fieldIndex] || value > MAX_VALUES[fieldIndex]) {
            throw new IllegalArgumentException(FIELD_NAMES[fieldIndex] + " value " + value +
                    " out of range [" + MIN_VALUES[fieldIndex] + "," + MAX_VALUES[fieldIndex] + "]");
        }
    }

    public LocalDateTime getNextFireTime(LocalDateTime afterTime) {
        return getNextFireTime(afterTime, 1000);
    }

    public LocalDateTime getNextFireTime(LocalDateTime afterTime, int maxAttempts) {
        LocalDateTime nextTime = afterTime.plusSeconds(1).withNano(0);
        int attempts = 0;

        while (attempts < maxAttempts) {
            attempts++;

            int year = nextTime.getYear();
            if (!yearSet.get(year)) {
                nextTime = nextTime.withYear(yearSet.nextSetBit(year));
                nextTime = nextTime.withMonth(1).withDayOfMonth(1).withHour(0).withMinute(0).withSecond(0);
                continue;
            }

            int month = nextTime.getMonthValue();
            if (!monthSet.get(month)) {
                int nextMonth = monthSet.nextSetBit(month);
                if (nextMonth < 0) {
                    nextTime = nextTime.plusYears(1).withMonth(1).withDayOfMonth(1).withHour(0).withMinute(0).withSecond(0);
                    continue;
                }
                nextTime = nextTime.withMonth(nextMonth).withDayOfMonth(1).withHour(0).withMinute(0).withSecond(0);
                continue;
            }

            int dayOfMonth = nextTime.getDayOfMonth();
            int dayOfWeek = nextTime.getDayOfWeek().getValue();
            int lastDayOfMonth = nextTime.getMonth().length(nextTime.toLocalDate().isLeapYear());

            boolean dayMatches = matchesDay(dayOfMonth, dayOfWeek, lastDayOfMonth, nextTime);

            if (!dayMatches) {
                nextTime = nextTime.plusDays(1).withHour(0).withMinute(0).withSecond(0);
                continue;
            }

            int hour = nextTime.getHour();
            if (!hourSet.get(hour)) {
                int nextHour = hourSet.nextSetBit(hour);
                if (nextHour < 0) {
                    nextTime = nextTime.plusDays(1).withHour(0).withMinute(0).withSecond(0);
                    continue;
                }
                nextTime = nextTime.withHour(nextHour).withMinute(0).withSecond(0);
                continue;
            }

            int minute = nextTime.getMinute();
            if (!minuteSet.get(minute)) {
                int nextMinute = minuteSet.nextSetBit(minute);
                if (nextMinute < 0) {
                    nextTime = nextTime.plusHours(1).withMinute(0).withSecond(0);
                    continue;
                }
                nextTime = nextTime.withMinute(nextMinute).withSecond(0);
                continue;
            }

            int second = nextTime.getSecond();
            if (!secondSet.get(second)) {
                int nextSecond = secondSet.nextSetBit(second);
                if (nextSecond < 0) {
                    nextTime = nextTime.plusMinutes(1).withSecond(0);
                    continue;
                }
                nextTime = nextTime.withSecond(nextSecond);
            }

            return nextTime;
        }

        throw new IllegalArgumentException("Could not find next fire time for cron: " + cronExpression +
                " after " + afterTime + " within " + maxAttempts + " attempts");
    }

    private boolean matchesDay(int dayOfMonth, int dayOfWeek, int lastDayOfMonth, LocalDateTime time) {
        boolean domMatch = true;
        boolean dowMatch = true;

        if (dayOfMonthSpecified) {
            domMatch = matchesDayOfMonth(dayOfMonth, lastDayOfMonth, time);
        }

        if (dayOfWeekSpecified) {
            dowMatch = matchesDayOfWeek(dayOfWeek, time);
        }

        if (dayOfMonthSpecified && dayOfWeekSpecified) {
            return domMatch || dowMatch;
        }

        return domMatch && dowMatch;
    }

    private boolean matchesDayOfMonth(int dayOfMonth, int lastDayOfMonth, LocalDateTime time) {
        if (dayOfMonthSet.get(dayOfMonth)) {
            return true;
        }

        for (int i = dayOfMonthSet.nextSetBit(32); i >= 32; i = dayOfMonthSet.nextSetBit(i + 1)) {
            int encoded = i - 32;
            if (encoded < 32) {
                int targetDay = encoded;
                if (isNearestWeekday(targetDay, dayOfMonth, lastDayOfMonth, time)) {
                    return true;
                }
            }
        }

        if (dayOfMonthSet.get(32) && dayOfMonth == lastDayOfMonth) {
            return true;
        }

        return false;
    }

    private boolean isNearestWeekday(int targetDay, int actualDay, int lastDayOfMonth, LocalDateTime time) {
        int target = Math.min(targetDay, lastDayOfMonth);
        LocalDateTime targetDate = time.withDayOfMonth(target);
        DayOfWeek dow = targetDate.getDayOfWeek();

        int adjustedDay;
        if (dow == DayOfWeek.SATURDAY) {
            adjustedDay = target > 1 ? target - 1 : target + 2;
        } else if (dow == DayOfWeek.SUNDAY) {
            adjustedDay = target < lastDayOfMonth ? target + 1 : target - 2;
        } else {
            adjustedDay = target;
        }

        return actualDay == adjustedDay;
    }

    private boolean matchesDayOfWeek(int dayOfWeek, LocalDateTime time) {
        if (dayOfWeekSet.get(dayOfWeek)) {
            return true;
        }

        int lastDayOfMonth = time.getMonth().length(time.toLocalDate().isLeapYear());
        if (dayOfMonthSet.get(8)) {
            int lastDayDow = time.withDayOfMonth(lastDayOfMonth).getDayOfWeek().getValue();
            if (lastDayDow == dayOfWeek) {
                return true;
            }
        }

        for (int i = dayOfWeekSet.nextSetBit(16); i >= 16; i = dayOfWeekSet.nextSetBit(i + 1)) {
            int dow = i & 0x0F;
            if ((i & 0xF0) == 0) {
                int lastDow = time.withDayOfMonth(lastDayOfMonth).getDayOfWeek().getValue();
                int targetDay = lastDayOfMonth - ((lastDow - dow + 7) % 7);
                if (time.getDayOfMonth() == targetDay) {
                    return true;
                }
            } else {
                int nth = (i >> 4) & 0x0F;
                int firstDow = time.withDayOfMonth(1).getDayOfWeek().getValue();
                int targetDay = 1 + ((dow - firstDow + 7) % 7) + (nth - 1) * 7;
                if (targetDay <= lastDayOfMonth && time.getDayOfMonth() == targetDay) {
                    return true;
                }
            }
        }

        return false;
    }

    public List<LocalDateTime> getNextFireTimes(LocalDateTime afterTime, int count) {
        List<LocalDateTime> times = new ArrayList<>();
        LocalDateTime current = afterTime;
        for (int i = 0; i < count; i++) {
            current = getNextFireTime(current);
            times.add(current);
        }
        return times;
    }

    public boolean isValid() {
        try {
            getNextFireTime(LocalDateTime.now());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    public static boolean isValidExpression(String cronExpression) {
        try {
            new CronExpressionParser(cronExpression);
            return true;
        } catch (Exception e) {
            return false;
        }
    }
}
