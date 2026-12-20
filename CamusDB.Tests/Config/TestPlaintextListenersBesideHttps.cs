/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Grpc.Net.Client;
using NUnit.Framework;

using CamusDB.Grpc;

namespace CamusDB.Tests.Config;

/// <summary>
/// With <c>https_certificate</c> set, the HTTP port and the client gRPC port keep serving their own
/// requests. A redirect to <c>https_port</c> in the shared pipeline once answered the plaintext gRPC
/// port with 307s that gRPC clients do not follow, and with a second TLS listener it failed every HTTP
/// request with a 500 because it could not pick the port to redirect to.
///
/// <para>These tests start the server binary from the test output directory, because the listeners and
/// the middleware order are set up in <c>Program.cs</c> and no in-process host runs that code. Each test
/// also checks that the HTTPS port answers, which proves the certificate was loaded and the node runs the
/// configuration under test.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestPlaintextListenersBesideHttps
{
    private static readonly TimeSpan StartupTimeout = TimeSpan.FromSeconds(90);

    private string directory = "";

    [SetUp]
    public void SetUp()
    {
        directory = Path.Combine(Path.GetTempPath(), "camusdb-listeners-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(directory);
    }

    [TearDown]
    public void TearDown()
    {
        try
        {
            Directory.Delete(directory, recursive: true);
        }
        catch (IOException)
        {
            // A storage file the stopped server still held is left for the OS temp cleanup.
        }
    }

    [Test]
    public async Task HttpsCertificateOnly_PlaintextGrpcAndHttpPortsAnswer()
    {
        string certificate = WriteSelfSignedPfx("api.pfx");

        await using ServerProcess server = await ServerProcess.StartAsync(directory, httpsCertificate: certificate, grpcCertificate: null);

        Assert.AreEqual(HttpStatusCode.OK, await server.GetHttpsPingStatusAsync(), server.Describe("HTTPS /ping"));

        using GrpcChannel channel = GrpcChannel.ForAddress($"http://127.0.0.1:{server.GrpcPort}");
        PingReply reply = await new CamusSql.CamusSqlClient(channel).PingAsync(new PingRequest(), deadline: DeadlineFromNow());
        Assert.AreEqual("pong", reply.Message, server.Describe("plaintext gRPC Ping"));

        Assert.AreEqual(HttpStatusCode.OK, await server.GetHttpPingStatusAsync(), server.Describe("HTTP /ping"));
    }

    [Test]
    public async Task HttpsAndGrpcCertificates_HttpPortAnswersPing()
    {
        string httpsCertificate = WriteSelfSignedPfx("api.pfx");
        string grpcCertificate = WriteSelfSignedPfx("grpc.pfx");

        await using ServerProcess server = await ServerProcess.StartAsync(directory, httpsCertificate, grpcCertificate);

        Assert.AreEqual(HttpStatusCode.OK, await server.GetHttpsPingStatusAsync(), server.Describe("HTTPS /ping"));

        // Two TLS listeners gave the redirect two candidate ports, and it failed this request with a 500.
        Assert.AreEqual(HttpStatusCode.OK, await server.GetHttpPingStatusAsync(), server.Describe("HTTP /ping"));

        using GrpcChannel channel = GrpcChannel.ForAddress($"https://127.0.0.1:{server.GrpcPort}", new GrpcChannelOptions
        {
            HttpHandler = new SocketsHttpHandler
            {
                SslOptions = { RemoteCertificateValidationCallback = static (_, _, _, _) => true },
            },
        });
        PingReply reply = await new CamusSql.CamusSqlClient(channel).PingAsync(new PingRequest(), deadline: DeadlineFromNow());
        Assert.AreEqual("pong", reply.Message, server.Describe("TLS gRPC Ping"));
    }

    private static DateTime DeadlineFromNow() => DateTime.UtcNow.AddSeconds(30);

    private string WriteSelfSignedPfx(string fileName)
    {
        using RSA key = RSA.Create(2048);
        CertificateRequest request = new("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);

        SubjectAlternativeNameBuilder names = new();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());

        using X509Certificate2 certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddDays(1));

        string path = Path.Combine(directory, fileName);
        File.WriteAllBytes(path, certificate.Export(X509ContentType.Pfx));
        return path;
    }

    /// <summary>
    /// One server process started from the test output directory with its own configuration file, data
    /// directory and free ports. It runs on workstation GC so the dev memory profile does not relaunch it
    /// as a child process, and it gets a clean environment for the variables that would change its
    /// listeners or its configuration lookup. Disposing it kills the process tree.
    /// </summary>
    private sealed class ServerProcess : IAsyncDisposable
    {
        private static readonly string[] ClearedVariables =
        [
            "CAMUS_CONFIG_PATH", "ASPNETCORE_URLS", "ASPNETCORE_HTTP_PORTS", "ASPNETCORE_HTTPS_PORT",
            "ASPNETCORE_HTTPS_PORTS", "DOTNET_URLS", "CAMUSDB_AUTH_TOKEN_KEY", "CAMUSDB_BOOTSTRAP_USER",
            "CAMUSDB_BOOTSTRAP_PASSWORD", "CAMUSDB_NODE_SECRET",
        ];

        private readonly Process process;
        private readonly StringBuilder output = new();
        private readonly HttpClient httpClient;
        private readonly HttpClient httpsClient;

        public int HttpPort { get; }
        public int HttpsPort { get; }
        public int GrpcPort { get; }

        private ServerProcess(Process process, int httpPort, int httpsPort, int grpcPort)
        {
            this.process = process;
            HttpPort = httpPort;
            HttpsPort = httpsPort;
            GrpcPort = grpcPort;

            // A redirect must show up as its own status, so the client does not follow it.
            httpClient = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false }) { Timeout = TimeSpan.FromSeconds(10) };
            httpsClient = new HttpClient(new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                SslOptions = { RemoteCertificateValidationCallback = static (_, _, _, _) => true },
            }) { Timeout = TimeSpan.FromSeconds(10) };
        }

        public static async Task<ServerProcess> StartAsync(string directory, string httpsCertificate, string? grpcCertificate)
        {
            string executable = Path.Combine(AppContext.BaseDirectory, OperatingSystem.IsWindows() ? "CamusDB.exe" : "CamusDB");
            if (!File.Exists(executable))
                Assert.Fail($"server binary not found at {executable}; the test project must reference the CamusDB project");

            (int httpPort, int httpsPort, int grpcPort) = (FreePort(), FreePort(), FreePort());

            string configPath = Path.Combine(directory, "config.yml");
            StringBuilder yaml = new();
            yaml.AppendLine($"data_dir: {Path.Combine(directory, "data")}");
            yaml.AppendLine("memory_profile: dev");
            yaml.AppendLine($"http_port: {httpPort}");
            yaml.AppendLine($"https_port: {httpsPort}");
            yaml.AppendLine($"grpc_port: {grpcPort}");
            yaml.AppendLine($"https_certificate: {httpsCertificate}");
            if (grpcCertificate is not null)
                yaml.AppendLine($"grpc_certificate: {grpcCertificate}");
            await File.WriteAllTextAsync(configPath, yaml.ToString());

            ProcessStartInfo info = new(executable)
            {
                ArgumentList = { "--config", configPath },
                WorkingDirectory = directory,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };

            foreach (string variable in ClearedVariables)
                info.Environment.Remove(variable);

            info.Environment["CAMUS_HOME"] = Path.Combine(directory, "home");
            info.Environment["CAMUSDB_AUTH_ENABLED"] = "false";
            info.Environment["DOTNET_gcServer"] = "0";
            info.Environment["ASPNETCORE_ENVIRONMENT"] = "Production";

            Process process = new() { StartInfo = info };
            ServerProcess server = new(process, httpPort, httpsPort, grpcPort);

            process.OutputDataReceived += (_, e) => server.Append(e.Data);
            process.ErrorDataReceived += (_, e) => server.Append(e.Data);
            process.Start();
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            try
            {
                await server.WaitUntilListeningAsync();
            }
            catch
            {
                await server.DisposeAsync();
                throw;
            }

            return server;
        }

        public async Task<HttpStatusCode> GetHttpPingStatusAsync()
        {
            using HttpResponseMessage response = await httpClient.GetAsync($"http://127.0.0.1:{HttpPort}/ping");
            return response.StatusCode;
        }

        public async Task<HttpStatusCode> GetHttpsPingStatusAsync()
        {
            using HttpResponseMessage response = await httpsClient.GetAsync($"https://127.0.0.1:{HttpsPort}/ping");
            return response.StatusCode;
        }

        /// <summary>Names the step and appends the end of the server log, for an assertion message.</summary>
        public string Describe(string step)
        {
            string log;
            lock (output)
                log = output.ToString();

            const int tail = 4000;
            return $"{step} on a node with HTTP {HttpPort}, HTTPS {HttpsPort}, gRPC {GrpcPort}. Server log:\n"
                   + (log.Length > tail ? log[^tail..] : log);
        }

        public async ValueTask DisposeAsync()
        {
            httpClient.Dispose();
            httpsClient.Dispose();

            try
            {
                if (!process.HasExited)
                    process.Kill(entireProcessTree: true);

                using CancellationTokenSource exitWait = new(TimeSpan.FromSeconds(30));
                await process.WaitForExitAsync(exitWait.Token);
            }
            catch (Exception ex) when (ex is InvalidOperationException or OperationCanceledException)
            {
                TestContext.Progress.WriteLine($"server process did not exit cleanly: {ex.Message}");
            }

            process.Dispose();
        }

        private void Append(string? line)
        {
            if (line is null)
                return;

            lock (output)
                output.AppendLine(line);
        }

        /// <summary>
        /// Waits until the HTTP port answers any status. The assertions decide which status is right, so
        /// a node that answers with a redirect or an error still counts as started.
        /// </summary>
        private async Task WaitUntilListeningAsync()
        {
            Stopwatch elapsed = Stopwatch.StartNew();

            while (elapsed.Elapsed < StartupTimeout)
            {
                if (process.HasExited)
                    Assert.Fail(Describe($"the server exited with code {process.ExitCode} during startup"));

                try
                {
                    await GetHttpPingStatusAsync();
                    return;
                }
                catch (HttpRequestException)
                {
                    // Not listening yet.
                }
                catch (TaskCanceledException)
                {
                    // The request timed out while the node was starting.
                }

                await Task.Delay(250);
            }

            Assert.Fail(Describe($"the HTTP port did not answer within {StartupTimeout.TotalSeconds} s"));
        }

        private static int FreePort()
        {
            using TcpListener listener = new(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }
}
