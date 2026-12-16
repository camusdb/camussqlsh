/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using System.Globalization;
using System.Text;

// The display text of an interval, in the form that psql shows: "5 days 12:37:00". The server sends an
// interval as its ISO-8601 text ("P5DT12H37M"), and reads both forms back.
internal static class IntervalText
{
    private const long MicrosPerSecond = 1_000_000;

    // What CamusDataReader.GetDataTypeName gives for an interval column. The column type is String, so
    // only this name tells an interval from a string such as 'P30D'. A server or a driver older than the
    // interval mark gives "String", and the ISO-8601 text then shows as it arrives.
    private const string DataTypeName = "Interval";

    internal static bool IsIntervalColumn(CamusDataReader reader, int ordinal)
    {
        return reader.GetDataTypeName(ordinal) == DataTypeName;
    }

    // Text that is not an ISO-8601 interval is returned as it is, so no value is lost.
    internal static string FromIso(string iso)
    {
        return CamusInterval.TryParse(iso, out CamusInterval interval) ? Format(interval) : iso;
    }

    // The rules of the PostgreSQL output style `postgres`. A part that is zero is left out, and a zero
    // interval is 00:00:00. Each part has its own sign. A positive part after a negative one gets a '+',
    // as in "-1 days +02:00:00".
    internal static string Format(CamusInterval interval)
    {
        StringBuilder text = new();
        bool afterNegative = false;

        AppendPart(text, interval.Months / 12, "year", ref afterNegative);
        AppendPart(text, interval.Months % 12, "mon", ref afterNegative);
        AppendPart(text, interval.Days, "day", ref afterNegative);

        if (interval.Microseconds != 0 || text.Length == 0)
            AppendTime(text, interval.Microseconds, afterNegative);

        return text.ToString();
    }

    private static void AppendPart(StringBuilder text, int value, string unit, ref bool afterNegative)
    {
        if (value == 0)
            return;

        if (text.Length > 0)
            text.Append(' ');

        if (afterNegative && value > 0)
            text.Append('+');

        text.Append(value.ToString(CultureInfo.InvariantCulture)).Append(' ').Append(unit);

        if (value != 1)
            text.Append('s');

        afterNegative = value < 0;
    }

    private static void AppendTime(StringBuilder text, long micros, bool afterNegative)
    {
        if (text.Length > 0)
            text.Append(' ');

        if (micros < 0)
            text.Append('-');
        else if (afterNegative)
            text.Append('+');

        // Unsigned, because the absolute value of long.MinValue does not fit in a long.
        ulong total = micros < 0 ? 0UL - (ulong)micros : (ulong)micros;
        ulong seconds = total / MicrosPerSecond;
        ulong fraction = total % MicrosPerSecond;

        text.Append(CultureInfo.InvariantCulture, $"{seconds / 3600:00}:{seconds / 60 % 60:00}:{seconds % 60:00}");

        if (fraction != 0)
            text.Append('.').Append(fraction.ToString("000000", CultureInfo.InvariantCulture).TrimEnd('0'));
    }
}
