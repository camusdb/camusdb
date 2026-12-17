/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Diagnostics;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// A background <c>ANALYZE</c> that stopped itself before it published. Nothing was persisted and the
/// table stays stale. It is an <see cref="OperationCanceledException"/>, as a cancelled token is, and it
/// adds the reason, so the scheduler can report it.
/// </summary>
/// <param name="outcome">A <see cref="ServerDiagnostics.Tags.AutoAnalyzeOutcome"/> value.</param>
/// <param name="message">What happened, for a log line or a test.</param>
internal sealed class AutoAnalyzeStoppedException(string outcome, string message) : OperationCanceledException(message)
{
    public string Outcome { get; } = outcome;
}
