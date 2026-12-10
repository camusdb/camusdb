/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;

using NUnit.Framework;

using CamusDB.Core.Config;

namespace CamusDB.Tests.Config;

/// <summary>
/// Covers <c>camusdb init</c> argument handling: a help request or an unknown argument must print
/// the usage and leave the disk untouched, and a plain run must still write the starter file.
/// Every test points <c>CAMUS_HOME</c> at a scratch directory that does not exist yet, so a run
/// that wrongly writes is visible as that directory appearing. The variable is process-wide, so the
/// fixture is <see cref="NonParallelizableAttribute"/>.
/// </summary>
[NonParallelizable]
public class TestInitCommand
{
    private string workingDirectory = "";

    private string camusHome = "";

    private string? savedCamusHome;

    [SetUp]
    public void SetUp()
    {
        savedCamusHome = Environment.GetEnvironmentVariable("CAMUS_HOME");

        workingDirectory = Path.Combine(Path.GetTempPath(), "camusdb-init-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(workingDirectory);

        camusHome = Path.Combine(workingDirectory, "home");
        Environment.SetEnvironmentVariable("CAMUS_HOME", camusHome);
    }

    [TearDown]
    public void TearDown()
    {
        Environment.SetEnvironmentVariable("CAMUS_HOME", savedCamusHome);

        if (Directory.Exists(workingDirectory))
            Directory.Delete(workingDirectory, recursive: true);
    }

    private static (int exitCode, string output, string error) Run(params string[] args)
    {
        using StringWriter output = new();
        using StringWriter error = new();

        int exitCode = InitCommand.Run(args, output, error);

        return (exitCode, output.ToString(), error.ToString());
    }

    [TestCase("--help")]
    [TestCase("--HELP")]
    [TestCase("-h")]
    [TestCase("-?")]
    public void TestHelpPrintsUsageAndWritesNothing(string helpFlag)
    {
        (int exitCode, string output, string error) = Run("init", helpFlag);

        Assert.AreEqual(0, exitCode);
        StringAssert.Contains("Usage: camusdb init [--force]", output);
        StringAssert.Contains(ConfigLocator.UserConfigPath(), output);
        StringAssert.Contains(ConfigLocator.DefaultDataDirectory(), output);
        Assert.AreEqual("", error);

        Assert.IsFalse(File.Exists(ConfigLocator.UserConfigPath()));
        Assert.IsFalse(Directory.Exists(camusHome));
    }

    [Test]
    public void TestHelpWithForcePrintsUsageAndWritesNothing()
    {
        (int exitCode, string output, _) = Run("init", "--force", "--help");

        Assert.AreEqual(0, exitCode);
        StringAssert.Contains("Usage: camusdb init", output);
        Assert.IsFalse(Directory.Exists(camusHome));
    }

    [TestCase("--bogus")]
    [TestCase("help")]
    [TestCase("--forc")]
    public void TestUnknownArgumentFailsAndWritesNothing(string argument)
    {
        (int exitCode, string output, string error) = Run("init", argument);

        Assert.AreEqual(1, exitCode);
        Assert.AreEqual("", output);
        StringAssert.Contains($"unknown argument '{argument}'", error);
        StringAssert.Contains("Usage: camusdb init", error);

        Assert.IsFalse(File.Exists(ConfigLocator.UserConfigPath()));
        Assert.IsFalse(Directory.Exists(camusHome));
    }

    /// <summary>
    /// An unknown argument next to a help request is still an error, as it is for the server's own
    /// flags, so a script that passed a bad flag sees a failure.
    /// </summary>
    [Test]
    public void TestUnknownArgumentWinsOverHelp()
    {
        (int exitCode, string output, string error) = Run("init", "--help", "--bogus");

        Assert.AreEqual(1, exitCode);
        Assert.AreEqual("", output);
        StringAssert.Contains("unknown argument '--bogus'", error);
        Assert.IsFalse(Directory.Exists(camusHome));
    }

    /// <summary>
    /// <c>--force</c> does not let an unknown argument through: an existing file keeps its contents.
    /// </summary>
    [Test]
    public void TestUnknownArgumentWithForceLeavesExistingFileAlone()
    {
        string configPath = ConfigLocator.UserConfigPath();
        Directory.CreateDirectory(Path.GetDirectoryName(configPath)!);
        File.WriteAllText(configPath, "mode: cluster\n");

        (int exitCode, _, _) = Run("init", "--force", "--bogus");

        Assert.AreEqual(1, exitCode);
        Assert.AreEqual("mode: cluster\n", File.ReadAllText(configPath));
        Assert.IsFalse(Directory.Exists(ConfigLocator.DefaultDataDirectory()));
    }

    [Test]
    public void TestPlainInitWritesConfigAndDataDirectory()
    {
        (int exitCode, string output, string error) = Run("init");

        Assert.AreEqual(0, exitCode);
        Assert.AreEqual("", error);
        StringAssert.Contains($"Wrote {ConfigLocator.UserConfigPath()}", output);

        Assert.IsTrue(File.Exists(ConfigLocator.UserConfigPath()));
        Assert.IsTrue(Directory.Exists(ConfigLocator.DefaultDataDirectory()));
        StringAssert.Contains($"data_dir: {ConfigLocator.DefaultDataDirectory()}", File.ReadAllText(ConfigLocator.UserConfigPath()));
    }

    [Test]
    public void TestExistingConfigNeedsForceToOverwrite()
    {
        string configPath = ConfigLocator.UserConfigPath();
        Directory.CreateDirectory(Path.GetDirectoryName(configPath)!);
        File.WriteAllText(configPath, "mode: cluster\n");

        (int refusedExitCode, _, string refusedError) = Run("init");

        Assert.AreEqual(1, refusedExitCode);
        StringAssert.Contains("already exists", refusedError);
        Assert.AreEqual("mode: cluster\n", File.ReadAllText(configPath));

        (int forcedExitCode, _, _) = Run("init", "-f");

        Assert.AreEqual(0, forcedExitCode);
        StringAssert.Contains("mode: standalone", File.ReadAllText(configPath));
    }
}
