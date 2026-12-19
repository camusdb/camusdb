/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Config;

/// <summary>
/// Refuses to start a node whose backup directory (<c>kahuna.backup_dir</c>) other users can change: a
/// symbolic link, or on POSIX a directory its group or other users can write to. A backup holds the
/// data of every database, and a user who can write to the directory can replace an artifact and the
/// digest recorded for it.
///
/// <para>The embedded Kahuna node applies the same rule when it is built and throws an internal
/// exception whose message names neither the directory nor its mode. The host builds the node during
/// its own start, so that exception ends the process as an unhandled one. This check runs first, on
/// the final configuration, and gives the operator the directory, the mode and the repair command.</para>
///
/// <para>The rule matches Kahuna's: a directory that does not exist is accepted, because the node
/// creates it with mode 0700, and a directory with group or other read access is accepted, because the
/// node restricts it to 0700 when it opens it. On Windows only the link check applies; access there
/// comes from the ACL the directory inherits.</para>
///
/// <para>The check reads the directory once, at start. Kahuna repeats its own check at the start of
/// each backup, restore and garbage-collection pass, and <c>BackupManager</c> maps that refusal to the
/// same code, so a directory that becomes unsafe while the server runs is refused there.</para>
/// </summary>
public static class BackupDirectoryStartupCheck
{
    private const UnixFileMode GroupOrOtherWrite = UnixFileMode.GroupWrite | UnixFileMode.OtherWrite;

    /// <summary>
    /// Throws <see cref="CamusDBErrorCodes.BackupInsecureRoot"/> when <paramref name="backupDir"/> is a
    /// symbolic link or is writable by its group or by other users. A null or blank value means backups
    /// are off and is accepted. Call it after every configuration layer is applied and before the node
    /// is built.
    /// </summary>
    public static void Validate(string? backupDir)
    {
        if (string.IsNullOrWhiteSpace(backupDir) || !Directory.Exists(backupDir))
            return;

        if (File.GetAttributes(backupDir).HasFlag(FileAttributes.ReparsePoint))
            throw new CamusDBException(
                CamusDBErrorCodes.BackupInsecureRoot,
                $"'kahuna.backup_dir' ({backupDir}) is a symbolic link{DescribeLinkTarget(backupDir)}. The server writes " +
                "backups only to a directory that is not a link, because the user who owns the link can point it " +
                "at another directory. Set 'kahuna.backup_dir' to the directory itself, with mode 0700 and owned by " +
                "the server's user.");

        if (OperatingSystem.IsWindows())
            return;

        UnixFileMode mode = File.GetUnixFileMode(backupDir);
        if ((mode & GroupOrOtherWrite) == 0)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.BackupInsecureRoot,
            $"'kahuna.backup_dir' ({backupDir}) has mode {FormatMode(mode)}: its group or other users can write to " +
            "it, so another user could change or replace a backup. Restrict it to the server's user with " +
            $"\"chmod 700 '{backupDir}'\" and start the server again.");
    }

    /// <summary>The mode as four octal digits, the form <c>chmod</c> and <c>stat</c> use.</summary>
    private static string FormatMode(UnixFileMode mode) => Convert.ToString((int)mode, 8).PadLeft(4, '0');

    /// <summary>
    /// Names where the link points, for the message. Empty when the target cannot be read: the refusal
    /// stands without it.
    /// </summary>
    private static string DescribeLinkTarget(string path)
    {
        try
        {
            return Directory.ResolveLinkTarget(path, returnFinalTarget: false) is { } target
                ? $" to '{target.FullName}'"
                : "";
        }
        catch (IOException)
        {
            return "";
        }
        catch (UnauthorizedAccessException)
        {
            return "";
        }
    }
}
