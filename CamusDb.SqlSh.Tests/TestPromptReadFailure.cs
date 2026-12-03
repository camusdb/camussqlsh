/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;
using NUnit.Framework;
using Spectre.Console;

namespace CamusDb.SqlSh.Tests;

// Without the line editor, the prompt reads a line through Spectre.Console. Spectre turns its prompts
// off when it sees no terminal, and also when a CI variable such as GITHUB_ACTIONS is set, so each read
// fails. Before, the shell printed the error and read again, without end.
public sealed class TestPromptReadFailure
{
    [Test]
    public async Task TestShellStopsWhenPromptCannotRead()
    {
        ShellSession session = new(
            new CamusConnection(new CamusConnectionStringBuilder("Endpoint=http://127.0.0.1:1;Database=va")),
            "Endpoint=http://127.0.0.1:1;Database=va", editor: null, history: null, new ResultWriter(null));

        Environment.ExitCode = 0;

        try
        {
            string output = await ConsoleCapture.CaptureAsync(async () =>
            {
                // On another thread, because a loop that does not end does not give the thread back.
                Task run = Task.Run(() => new InteractiveShell(session).RunAsync());

                Task first = await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(10)));
                Assert.That(first, Is.SameAs(run), "The prompt loop did not stop.");

                await run;
            }, InteractionSupport.No);

            Assert.That(Environment.ExitCode, Is.EqualTo(1));
            Assert.That(output, Does.Contain("Failed to read input in non-interactive mode."));
            Assert.That(output, Does.Contain("The prompt cannot read input here."));
        }
        finally
        {
            Environment.ExitCode = 0;
        }
    }
}
