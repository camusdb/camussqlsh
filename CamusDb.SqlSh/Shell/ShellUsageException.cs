/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

// A shell command with a bad argument, such as `\plan tables` or `backup lst`. The shell sent nothing
// to the server, so an open transaction stays open.
//
// At the prompt, the shell shows the message and the next prompt, as before. In -e, -f and `source`,
// the script stops with exit status 1, as after a failed statement. Before, the shell showed the
// message and went on, so a CI job reported success for a script that did not do all its work.
internal sealed class ShellUsageException(string message, Action? writeDetails = null) : Exception(message)
{
    // Writes more help after the message, such as the list of the backup commands. Null when the
    // message is all the help.
    public Action? WriteDetails { get; } = writeDetails;
}
