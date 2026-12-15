/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.App.Controllers;
using CamusDB.App.Services;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// What a refused login writes to the log. The account name comes from a caller that is not
/// authenticated, so the line that records it has a bounded size and stays one line.
/// </summary>
[TestFixture]
internal sealed class TestLoginAudit : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "login-audit-test-key-padded-to-the-32-byte-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    /// <summary>Keeps every formatted message, so a test reads the line an operator would.</summary>
    private sealed class RecordingLogger : ILogger<ICamusDB>
    {
        public readonly List<string> Lines = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(formatter(state, exception));
    }

    [Test]
    public void AnAccountNameIsCutAndKeptOnOneLine()
    {
        Assert.AreEqual("alice", AuthAudit.LoggableAccount("alice"));
        Assert.AreEqual("", AuthAudit.LoggableAccount(""));

        string atCeiling = new('a', CamusDBConstants.MaxAccountNameLength);
        Assert.AreEqual(atCeiling, AuthAudit.LoggableAccount(atCeiling));

        string cut = AuthAudit.LoggableAccount(new string('b', 4_000_000));
        Assert.Less(cut.Length, CamusDBConstants.MaxAccountNameLength + 40);
        StringAssert.EndsWith("(4000000 characters)", cut);

        Assert.AreEqual("admin?Login succeeded for root", AuthAudit.LoggableAccount("admin\nLogin succeeded for root"));

        // A cut that falls between the two halves of a surrogate pair keeps neither half.
        string emoji = new string('c', CamusDBConstants.MaxAccountNameLength - 1) + "\U0001F600" + "tail";
        string cutEmoji = AuthAudit.LoggableAccount(emoji);
        Assert.IsFalse(cutEmoji.Any(char.IsSurrogate), cutEmoji);
    }

    /// <summary>
    /// The real <c>/login</c> route, with a name of a million characters: the request is refused, and
    /// the warning it logs carries the cut name, so one request cannot write a megabyte to the log.
    /// </summary>
    [Test]
    public async Task ARefusedLoginWithAHugeName_LogsABoundedLine()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        RecordingLogger log = new();

        string body = "{\"user\":\"" + new string('x', 1_000_000) + "\",\"password\":\"wrong\"}";
        byte[] bytes = Encoding.UTF8.GetBytes(body);

        DefaultHttpContext http = new();
        http.Request.Method = "POST";
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.ContentType = "application/json";
        http.Request.IsHttps = true;
        http.Connection.RemoteIpAddress = IPAddress.Parse("10.0.0.5");
        http.Response.Body = new MemoryStream();

        AuthController controller = new(executor, new HttpTransactionCoordinator(executor), log, Options)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };

        JsonResult result = await controller.Login();

        Assert.AreEqual(StatusCodes.Status400BadRequest, result.StatusCode);

        string line = log.Lines.Single(l => l.StartsWith("Login failed", StringComparison.Ordinal));
        Assert.Less(line.Length, 1_000, line[..Math.Min(line.Length, 200)]);
        StringAssert.Contains("(1000000 characters)", line);
        StringAssert.Contains(CamusDBErrorCodes.InvalidInput, line);
    }
}
