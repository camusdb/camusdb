
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core;
using CamusDB.App.Models;
using Microsoft.AspNetCore.Mvc;
using CamusDB.Core.Transactions;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.App.Services;

namespace CamusDB.App.Controllers;

[ApiController]
public sealed class InsertController : CommandsController
{
    public InsertController(CommandExecutor executor, HttpTransactionCoordinator transactions, ILogger<ICamusDB> logger, CamusDBOptions options) : base(executor, transactions, logger, options)
    {

    }

    [HttpPost]
    [Route("/insert")]
    public async Task<JsonResult> Insert()
    {
        try
        {
            using StreamReader reader = new(Request.Body);
            string body = await reader.ReadToEndAsync(HttpContext.RequestAborted).ConfigureAwait(false);

            Log.LogRequestBody(logger, body);

            InsertRequest? request = ParseBody<InsertRequest>(body);
            if (request == null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Insert request is not valid");

            if (request.Values is null)
            {
                // A refused request ends the transaction, as a failed SQL statement does.
                CamusDBException refusal = new(CamusDBErrorCodes.InvalidInput, "Insert values are not valid");
                await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, refusal).ConfigureAwait(false);
                throw refusal;
            }

            // Explicit (caller-supplied) transaction — client handles retry and lifecycle.
            if (request.TxnIdPT > 0)
            {
                using RunningStatement statement = transactions.EnterStatement(request.TxnIdPT, request.TxnIdCounter);
                KvTransaction txnState = statement.Transaction;
                try
                {
                    InsertTicket ticket = new(
                        txnState: txnState,
                        databaseName: request.DatabaseName ?? "",
                        tableName: request.TableName ?? "",
                        values: new List<Dictionary<string, ColumnValue>>() { request.Values }
                    );
                    InsertResult result = await executor.Insert(ticket).ConfigureAwait(false);
                    return new JsonResult(new InsertResponse("ok", result.InsertedRows));
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    throw;
                }
            }

            // Autocommit: retry transparently on transient serialization failures when the
            // resolved level is Serializable; run once for Read Committed.
            int insertedRows = 0;
            Kommander.Time.HLCTimestamp causalToken = default;

            async Task AutocommitBody(CancellationToken ct)
            {
                KvTransaction tx = await transactions.StartAsync(request.DatabaseName ?? "", null, null, cancellationToken: ct).ConfigureAwait(false);
                try
                {
                    InsertTicket ticket = new(
                        txnState: tx,
                        databaseName: request.DatabaseName ?? "",
                        tableName: request.TableName ?? "",
                        values: new List<Dictionary<string, ColumnValue>>() { request.Values }
                    );
                    InsertResult r = await executor.Insert(ticket).ConfigureAwait(false);
                    causalToken = await transactions.CommitAsync(r.Database, tx, CancellationToken.None).ConfigureAwait(false);
                    insertedRows = r.InsertedRows;
                }
                catch
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }

            // The client's disconnect reaches the begin and the retries, and never the commit or the
            // rollback: a finalize that a disconnect cuts leaves its locks to expire.
            CancellationToken requestAborted = HttpContext.RequestAborted;
            if (options.DefaultIsolationLevel == CamusIsolationLevel.Serializable)
                await SerializableRetryHelper.ExecuteAutocommitAsync(AutocommitBody, cancellationToken: requestAborted).ConfigureAwait(false);
            else
                await AutocommitBody(requestAborted).ConfigureAwait(false);

            return new JsonResult(new InsertResponse("ok", insertedRows) { CausalToken = causalToken.IsNull() ? null : causalToken });
        }
        catch (CamusDBException e)
        {
            LogCommandFailure(e);

            return new JsonResult(new InsertResponse("failed", e.Code, e.Message)) { StatusCode = CamusDBErrorCodes.GetHttpStatus(e.Code) };
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            return new JsonResult(new InsertResponse("failed", UnclassifiedErrorCode, LogClientClosedRequest())) { StatusCode = StatusCodes.Status499ClientClosedRequest };
        }
        catch (Exception e)
        {
            logger.LogError("{Name}: {Message}\n{StackTrace}", e.GetType().Name, e.Message, e.StackTrace);

            return new JsonResult(new InsertResponse("failed", UnclassifiedErrorCode, LogUnclassifiedFailure(e))) { StatusCode = 500 };
        }
    }
}
