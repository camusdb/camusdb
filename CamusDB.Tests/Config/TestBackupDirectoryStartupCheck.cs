/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Config;

namespace CamusDB.Tests.Config;

/// <summary>
/// A backup directory that other users can change must stop the start with a message the operator can
/// act on: the directory, its mode and the repair command. These cases pin which directories the check
/// refuses, that it accepts the ones the node itself restricts or creates, and that it changes nothing
/// on disk.
/// </summary>
[TestFixture]
public sealed class TestBackupDirectoryStartupCheck
{
    private const UnixFileMode OwnerOnly =
        UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

    private string root = "";

    [SetUp]
    public void CreateRoot()
    {
        root = Path.Combine(Path.GetTempPath(), "camusdb-backup-dir-check-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
    }

    [TearDown]
    public void DeleteRoot()
    {
        if (Directory.Exists(root))
            Directory.Delete(root, recursive: true);
    }

    private string CreateDirectory(string name, UnixFileMode mode)
    {
        string path = Path.Combine(root, name);
        Directory.CreateDirectory(path);

        // Windows has no file modes. The tests that need a mode are ignored there.
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(path, mode);

        return path;
    }

    private static CamusDBException AssertRefused(string path)
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() => BackupDirectoryStartupCheck.Validate(path))!;
        Assert.AreEqual(CamusDBErrorCodes.BackupInsecureRoot, ex.Code);
        StringAssert.Contains("'kahuna.backup_dir'", ex.Message);
        StringAssert.Contains(path, ex.Message);
        return ex;
    }

    private static void RequirePosix()
    {
        if (OperatingSystem.IsWindows())
            Assert.Ignore("File modes apply to POSIX systems only.");
    }

    [Test]
    public void UnsetOrBlankDirectory_IsAccepted()
    {
        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate(null));
        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate(""));
        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate("   "));
    }

    [Test]
    public void MissingDirectory_IsAcceptedAndNotCreated()
    {
        string path = Path.Combine(root, "not-there");

        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate(path));
        Assert.IsFalse(Directory.Exists(path));
    }

    [Test]
    public void OwnerOnlyDirectory_IsAccepted()
    {
        RequirePosix();

        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate(CreateDirectory("backups", OwnerOnly)));
    }

    [Test]
    public void DirectoryReadableByGroupAndOthers_IsAccepted()
    {
        RequirePosix();

        string path = CreateDirectory(
            "backups",
            OwnerOnly | UnixFileMode.GroupRead | UnixFileMode.GroupExecute | UnixFileMode.OtherRead | UnixFileMode.OtherExecute);

        Assert.DoesNotThrow(() => BackupDirectoryStartupCheck.Validate(path));
    }

    [Test]
    public void GroupWritableDirectory_IsRefusedWithModeAndRepairCommand()
    {
        RequirePosix();

        string path = CreateDirectory(
            "backups",
            OwnerOnly | UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
            UnixFileMode.OtherRead | UnixFileMode.OtherExecute);

        CamusDBException ex = AssertRefused(path);

        StringAssert.Contains("mode 0775", ex.Message);
        StringAssert.Contains($"chmod 700 '{path}'", ex.Message);
    }

    [Test]
    public void WorldWritableDirectory_IsRefused()
    {
        RequirePosix();

        string path = CreateDirectory("backups", OwnerOnly | UnixFileMode.OtherWrite);

        CamusDBException ex = AssertRefused(path);

        StringAssert.Contains("mode 0702", ex.Message);
    }

    [Test]
    public void RefusedDirectory_KeepsItsMode()
    {
        RequirePosix();

        UnixFileMode mode = OwnerOnly | UnixFileMode.GroupWrite;
        string path = CreateDirectory("backups", mode);

        AssertRefused(path);

        if (!OperatingSystem.IsWindows())
            Assert.AreEqual(mode, File.GetUnixFileMode(path));
    }

    [Test]
    public void SymbolicLinkToOwnerOnlyDirectory_IsRefusedAndNamesTheTarget()
    {
        RequirePosix();

        string target = CreateDirectory("real", OwnerOnly);
        string link = Path.Combine(root, "link");
        Directory.CreateSymbolicLink(link, target);

        CamusDBException ex = AssertRefused(link);

        StringAssert.Contains("symbolic link", ex.Message);
        StringAssert.Contains(target, ex.Message);
    }
}
