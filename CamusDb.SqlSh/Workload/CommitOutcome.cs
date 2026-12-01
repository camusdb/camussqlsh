
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Client;

/// <summary>
/// Reads the exception of a commit that went out. When the server sent no verdict, the commit can have
/// applied, so the workload must not count it as an error.
///
/// <para>The rules are those of <c>ErrorClassifier.Classify(ex, commitSubmitted: true)</c> in
/// <c>CamusDB.Workload</c>. Keep the two in step.</para>
/// </summary>
internal static class CommitOutcome
{
    /// <summary>The server could not read back the outcome of the transaction.</summary>
    private const string TransactionAlreadyCompletedCode = "CADB0501";

    /// <summary>The outcome is not known yet. The client retries it, and this is what is left after the last retry.</summary>
    private const string FinalizeUnresolvedCode = "CADB0509";

    /// <summary>
    /// An unexpected exception on the server, or a transport failure that the client gave this code.
    /// Neither says what happened to the transaction.
    /// </summary>
    private const string InternalUnmappedCode = "CADB0000";

    /// <summary>
    /// True when <paramref name="ex"/>, thrown after the commit went out, carries no verdict: a cancel, a
    /// timeout, a cut connection, or a server code that says the outcome is not known. False when the
    /// server answered with a verdict, or when the client could not connect, so the commit never went out.
    /// </summary>
    internal static bool IsUnknown(Exception ex)
    {
        if (ex is not CamusException camus)
            return true;

        if (camus.Code == CamusClientErrorCodes.EndpointUnreachable)
            return false;

        if (camus.Code is TransactionAlreadyCompletedCode or FinalizeUnresolvedCode or InternalUnmappedCode)
            return true;

        // A code is the answer of the server: a conflict, a constraint, any refusal. Nothing applied.
        if (!string.IsNullOrEmpty(camus.Code))
            return false;

        // With no code, only the text tells a lost answer from a refusal whose code the wire dropped.
        return LooksLikeTransportFailure(camus.Message);
    }

    private static bool LooksLikeTransportFailure(string message)
        => Contains(message, "deadline")
            || Contains(message, "Unavailable")
            || Contains(message, "Cancelled")
            || Contains(message, "Canceled")
            || Contains(message, "response ended prematurely")
            || Contains(message, "ResponseEnded")
            || Contains(message, "Error starting gRPC call")
            || Contains(message, "Error reading next message")
            || Contains(message, "Error writing")
            || Contains(message, "request was aborted")
            || Contains(message, "Connection reset")
            || Contains(message, "connection was closed");

    private static bool Contains(string message, string value) => message.Contains(value, StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// A commit went out and no verdict came back. The server can have applied it. The inner exception is
/// the one that the client threw.
/// </summary>
internal sealed class CommitOutcomeUnknownException(Exception inner)
    : Exception("The commit went out, but no answer came back: " + inner.Message, inner);
