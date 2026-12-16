/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// The text of a timestamp and of an interval in a table, in \G and in the full-screen mode: the form
// that psql shows.
public sealed class TestTemporalDisplay
{
    private static readonly DateTime Instant = new(2012, 12, 31, 12, 36, 0, DateTimeKind.Utc);

    private static ColumnValue Text(string value) => new() { Type = ColumnType.String, StrValue = value };

    private static ColumnValue Timestamp(DateTime value) => new() { Type = ColumnType.DateTime, LongValue = value.Ticks };

    // Each expected text is the output of PostgreSQL with intervalstyle = postgres.
    [TestCase("P5DT12H37M", "5 days 12:37:00")]
    [TestCase("PT0S", "00:00:00")]
    [TestCase("P1D", "1 day")]
    [TestCase("P1Y2M3DT4H5M6.5S", "1 year 2 mons 3 days 04:05:06.5")]
    [TestCase("P43Y9M27D", "43 years 9 mons 27 days")]
    [TestCase("P-1DT2H", "-1 days +02:00:00")]
    [TestCase("P1DT-2H", "1 day -02:00:00")]
    [TestCase("P-1Y-2M3DT-4H-5M-6.5S", "-1 years -2 mons +3 days -04:05:06.5")]
    [TestCase("PT100H", "100:00:00")]
    [TestCase("PT-0.000001S", "-00:00:00.000001")]
    public void TestIntervalText(string iso, string expected)
    {
        Assert.That(IntervalText.FromIso(iso), Is.EqualTo(expected));
    }

    [Test]
    public void TestSmallestIntervalTimeDoesNotOverflow()
    {
        Assert.That(IntervalText.Format(new CamusInterval(0, 0, long.MinValue)), Is.EqualTo("-2562047788:00:54.775808"));
    }

    [Test]
    public void TestTextThatIsNotAnIntervalStaysAsItIs()
    {
        Assert.That(IntervalText.FromIso("soon"), Is.EqualTo("soon"));
    }

    [TestCase(0, "2012-12-31 12:36:00")]
    [TestCase(5_000_000, "2012-12-31 12:36:00.5")]
    [TestCase(1_234_567, "2012-12-31 12:36:00.1234567")]
    public void TestTimestampText(long ticks, string expected)
    {
        Assert.That(ValueFormatter.Format(Timestamp(Instant.AddTicks(ticks))), Is.EqualTo(expected));
    }

    [Test]
    public void TestTimestampInAnArray()
    {
        ColumnValue array = new() { Type = ColumnType.Array, ArrayElementType = ColumnType.DateTime, ArrayValues = [Timestamp(Instant)] };

        Assert.That(ValueFormatter.Format(array), Is.EqualTo("[[2012-12-31 12:36:00]]"));
    }

    // A string column can hold the same text as an interval. Only the interval column changes.
    [TestCase(false)]
    [TestCase(true)]
    public async Task TestOnlyAnIntervalColumnChanges(bool vertical)
    {
        using MarkedReader reader = NewReader();

        string output = await ConsoleCapture.CaptureAsync(() => new ResultWriter(null).WriteRows(reader, vertical));

        Assert.That(output, Does.Contain("5 days 12:37:00"));
        Assert.That(output.Split("P5DT12H37M"), Has.Length.EqualTo(2), "the string column keeps its text");
    }

    [Test]
    public void TestNullIntervalStaysNull()
    {
        using MarkedReader reader = new(ColumnValue.Null, Text("P1D"));
        Assert.That(reader.Read(), Is.True);

        Assert.That(ConnectionHelper.ReadDisplayRow(reader)["difference"].Type, Is.EqualTo(ColumnType.Null));
    }

    [Test]
    public async Task TestJsonKeepsIsoText()
    {
        using MemoryStream output = new();
        using MarkedReader reader = NewReader();

        await new StructuredResultWriter(OutputFormat.Json, output).WriteAsync(reader);

        string json = System.Text.Encoding.UTF8.GetString(output.ToArray());
        Assert.That(json, Does.Contain("\"difference\": \"P5DT12H37M\""));
    }

    private static MarkedReader NewReader() => new(Text("P5DT12H37M"), Text("P5DT12H37M"));

    // A reader whose first column is an interval column. The name comes from the server's interval mark,
    // which the driver reads.
    private sealed class MarkedReader(ColumnValue difference, ColumnValue plain)
        : CamusDataReader(new CamusResultSet(["difference", "plain"], [difference, plain], 1, [ColumnType.String, ColumnType.String]))
    {
        public override string GetDataTypeName(int ordinal) => ordinal == 0 ? "Interval" : base.GetDataTypeName(ordinal);
    }
}
