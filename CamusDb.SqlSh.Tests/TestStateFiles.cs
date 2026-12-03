/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDb.SqlSh.Tui;
using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// The history file and the TUI tab file use the JSON source generator, because Native AOT turns off
// the reflection-based serializer. The file text must stay the same as the text that the reflection
// serializer wrote: then a file from an earlier version still loads, and an earlier version can read a
// new file.
public sealed class TestStateFiles
{
    private string dir = null!;

    [SetUp]
    public void CreateDirectory()
    {
        dir = Path.Combine(Path.GetTempPath(), $"camus-cli-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
    }

    [TearDown]
    public void DeleteDirectory()
    {
        Directory.Delete(dir, recursive: true);
    }

    // The default encoder escapes ' < and >, so the text shows that the options are still the defaults.
    [Test]
    public async Task TestHistoryKeepsItsFileText()
    {
        string path = Path.Combine(dir, "history.json");
        await File.WriteAllTextAsync(path, """["select 1","select \u0027a\u0027"]""");

        StatementHistory history = await StatementHistory.LoadAsync(path);
        Assert.That(history.Entries, Is.EqualTo(new[] { "select 1", "select 'a'" }));

        history.Add("select '<b>'");
        await history.SaveAsync();

        Assert.That(
            await File.ReadAllTextAsync(path),
            Is.EqualTo("""["select 1","select \u0027a\u0027","select \u0027\u003Cb\u003E\u0027"]"""));
    }

    // The keys are camel case and the text is indented.
    [Test]
    public void TestTabsKeepTheirFileText()
    {
        string path = Path.Combine(dir, "tui-tabs.json");
        TabStore store = new(path, legacyPath: null);

        store.Save(["select 1;", "show tables;"], 1);

        Assert.That(
            File.ReadAllText(path).ReplaceLineEndings("\n"),
            Is.EqualTo("{\n  \"active\": 1,\n  \"tabs\": [\n    \"select 1;\",\n    \"show tables;\"\n  ]\n}"));

        (List<string> tabs, int active) = store.Load();
        Assert.That(tabs, Is.EqualTo(new[] { "select 1;", "show tables;" }));
        Assert.That(active, Is.EqualTo(1));
    }
}
