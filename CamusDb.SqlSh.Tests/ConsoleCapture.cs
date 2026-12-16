/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Spectre.Console;

namespace CamusDb.SqlSh.Tests;

// Records what the shell writes to its console. NUnit runs the tests of this project one at a time, so
// the shared console can point at a recorder for the length of one call.
internal static class ConsoleCapture
{
    public static string Capture(Action write) => CaptureAsync(() =>
    {
        write();
        return Task.CompletedTask;
    }).GetAwaiter().GetResult();

    // `interactive` set to No gives the console of a CI job: Spectre.Console prompts then fail.
    public static async Task<string> CaptureAsync(Func<Task> write, InteractionSupport interactive = InteractionSupport.Detect)
    {
        IAnsiConsole previous = AnsiConsole.Console;
        StringWriter recorder = new();

        IAnsiConsole console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.No,
            ColorSystem = ColorSystemSupport.NoColors,
            Interactive = interactive,
            // Spectre.Console turns ANSI on when it sees GITHUB_ACTIONS, also with AnsiSupport.No. The
            // recorded text must be the same on each machine.
            Enrichment = new ProfileEnrichment { UseDefaultEnrichers = false },
            Out = new AnsiConsoleOutput(recorder),
        });
        console.Profile.Width = 1000;

        AnsiConsole.Console = console;

        try
        {
            await write();
        }
        finally
        {
            AnsiConsole.Console = previous;
        }

        return recorder.ToString();
    }
}
