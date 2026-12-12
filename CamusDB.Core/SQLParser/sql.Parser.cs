
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// Entrypoint for the SQL Parser
/// </summary>
internal partial class sqlParser
{
    public sqlParser() : base(null) { }

    /// <summary>
    /// True once the parse reduced a WITH clause. Only then does <see cref="Parse(string)"/> walk the
    /// tree for a WITH that is left to write out, so a statement without one pays nothing.
    /// </summary>
    private bool sawWith;

    public NodeAst Parse(string sqlStatement)
    {
        // Feed the SQL string straight into the scanner via SetSource(string). This avoids the
        // per-parse Encoding.Default.GetBytes(...) byte[] copy plus MemoryStream that the previous
        // path allocated, and reads the statement's chars directly — which also sidesteps the
        // Encoding.Default round-trip that could mangle non-ASCII identifiers/string literals.
        var scanner = new sqlScanner();
        scanner.SetSource(sqlStatement, 0);

        Scanner = scanner;

        Parse();

        if (!string.IsNullOrEmpty(scanner.YYError))
            throw new CamusDBException(CamusDBErrorCodes.SqlSyntaxError, scanner.YYError);

        NodeAst ast = CurrentSemanticValue.n;

        // Both passes run here, before the tree leaves the parser: the rebalance assigns child slots,
        // which is only allowed until the tree is shared (the parser cache hands one instance to
        // concurrent executions), and the depth check must precede every recursive walker.
        if (ast is not null)
        {
            // Before the other passes, so they see the CTE copies too.
            if (sawWith)
                ast = CommonTableExpressions.ExpandRemaining(ast);

            ExpressionChains.Normalize(ast);
            StatementDepthGuard.Enforce(ast);
        }

        return ast!;
    }

    /// <summary>
    /// The one guidance message every malformed SHOW RANGES / SHOW RANGE input gets. Naming all
    /// four accepted shapes is deliberate: the words RANGES, RANGE and ROW are matched as plain
    /// identifiers so they stay usable as column names, which means a typo reaches the parse action
    /// rather than the tokenizer and produces no positional hint of its own.
    /// </summary>
    private const string ShowRangesGuidance =
        "Expected: SHOW RANGES FROM TABLE <table>, SHOW RANGES FROM INDEX <table>@<index>, "
        + "SHOW RANGE FROM TABLE <table> FOR ROW (<value>, ...), or "
        + "SHOW RANGE FROM INDEX <table>@<index> FOR ROW (<value>, ...)";

    /// <summary>
    /// Validates the word after SHOW and enforces the plural/singular pairing: the plural RANGES
    /// form lists every span and takes no FOR ROW clause, while the singular RANGE form names one
    /// span and requires one. Accepting either word in either shape would let
    /// <c>SHOW RANGES ... FOR ROW</c> parse into a statement whose name contradicts its result.
    /// </summary>
    private static void RequireShowRangesWord(string? word, bool plural)
    {
        if (!string.Equals(word, plural ? "ranges" : "range", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, ShowRangesGuidance);
    }

    /// <summary>ROW is likewise a plain identifier, so the parse action is what pins the word.</summary>
    private static void RequireRowWord(string? word)
    {
        if (!string.Equals(word, "row", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, ShowRangesGuidance);
    }

    /// <summary>
    /// USAGE in <c>SHOW INDEX USAGE</c> is a plain identifier, so the parse action is what pins the
    /// word; anything else after <c>SHOW INDEX</c> is told the two accepted forms.
    /// </summary>
    private static void RequireIndexUsageWord(string? word)
    {
        if (!string.Equals(word, "usage", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "Expected: SHOW INDEX USAGE [FROM <table>] or SHOW INDEX FROM <table>");
    }

    /// <summary>
    /// CLUSTER and USAGE in <c>SHOW CLUSTER INDEX USAGE</c> are plain identifiers, so the parse action is
    /// what pins both words. A plain word before INDEX names no other statement.
    /// </summary>
    private static void RequireClusterIndexUsageWords(string? scope, string? word)
    {
        if (!string.Equals(scope, "cluster", StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(word, "usage", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "Expected: SHOW [CLUSTER] INDEX USAGE [FROM <table>]");
    }

    /// <summary>
    /// The error for a statement whose opening words name no CamusDB statement, as a syntax error.
    /// FLUSH, CANCEL, KILL, CALL and UPSERT open with a plain identifier, and EXTENSION, FUNCTION, PROCEDURE
    /// and TRIGGER follow CREATE, ALTER or DROP as one. Their productions therefore accept any word in that
    /// position, and the parse action checks it. A word that names none of those statements gets this
    /// error, which names the words in upper case. The form of the statement whose production matched
    /// is kept for a statement that starts with that statement's own words.
    /// </summary>
    private static CamusDBException UnsupportedStatement(string words) =>
        new(CamusDBErrorCodes.SqlSyntaxError, words.ToUpperInvariant() + " is not a supported statement");

    /// <summary>
    /// The kind of the object in <c>GRANT ... ON EXTENSION | FUNCTION | PROCEDURE name</c>, in lower case. The
    /// three words are plain identifiers, so they stay usable as table names, and any word in that position
    /// reaches this action. A word that PostgreSQL accepts there, such as TABLE or SCHEMA, gets the forms that
    /// CamusDB has.
    /// </summary>
    private static string GrantRoutineWord(string? word) => word?.ToLowerInvariant() switch
    {
        "extension" => "extension",
        "function" => "function",
        "procedure" => "procedure",
        _ => throw new CamusDBException(
            CamusDBErrorCodes.SqlSyntaxError,
            $"GRANT and REVOKE do not accept '{word}' after ON; the objects are *.*, <database>.*, <database>.<table>, " +
            "EXTENSION <name>, FUNCTION <name> and PROCEDURE <name>")
    };

    /// <summary>
    /// Checks that a plain identifier in a keyword position is <paramref name="expected"/> (any letter case).
    /// The edition statements spell EDITION and COMPLETE this way, so these words stay usable as
    /// names of tables and columns. A different word is a syntax error with <paramref name="guidance"/>.
    /// </summary>
    private static void RequireWord(string? word, string expected, string guidance)
    {
        if (!string.Equals(word, expected, StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.SqlSyntaxError, guidance);
    }

    private const string FlushGuidance = "Expected: FLUSH PRIVILEGES or FLUSH SESSIONS";

    private const string CancelGuidance = "Expected: CANCEL QUERY '<query_id>'";

    private const string KillGuidance = "Expected: KILL TRANSACTION '<transaction_id>'";

    private const string CallGuidance = "Expected: CALL <procedure>(<arguments>)";

    private const string UpsertGuidance = "Expected: UPSERT INTO <table> ...";

    /// <summary>
    /// The error for a statement whose first word is a plain identifier that the reduced production
    /// does not accept there. FLUSH, CANCEL, KILL, CALL and UPSERT share the plain-word statement
    /// shapes, so one of these words can reach the production of another, as in an incomplete
    /// <c>CALL p</c> or a lone <c>FLUSH</c>. Such a word gets the form of its own statement. Any
    /// other word gets <see cref="UnsupportedStatement"/>.
    /// </summary>
    private static CamusDBException StatementWordError(string? word)
    {
        string? guidance = word?.ToLowerInvariant() switch
        {
            "flush" => FlushGuidance,
            "cancel" => CancelGuidance,
            "kill" => KillGuidance,
            "call" => CallGuidance,
            "upsert" => UpsertGuidance,
            _ => null
        };

        if (guidance is null)
            return UnsupportedStatement(word ?? "");

        return new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);
    }

    /// <summary>
    /// Checks the plain identifier that opens a statement (FLUSH, CANCEL, KILL, CALL or UPSERT). These
    /// words are not reserved, so they stay usable as table and column names, and any first word
    /// reaches the action. A different word gets <see cref="StatementWordError"/>.
    /// </summary>
    private static void RequireStatementWord(string? word, string expected)
    {
        if (!string.Equals(word, expected, StringComparison.OrdinalIgnoreCase))
            throw StatementWordError(word);
    }

    /// <summary>
    /// The error for CREATE, ALTER or DROP followed by a plain identifier that the reduced production
    /// does not accept there. EXTENSION, FUNCTION, PROCEDURE and TRIGGER are plain identifiers, so an unknown
    /// object word such as SCHEMA, ROLE or POLICY reaches whichever of their productions its other
    /// tokens match. A word that names one of the four kinds of object gets that statement's form, for
    /// example for an incomplete <c>CREATE TRIGGER t</c>. Any other word gets
    /// <see cref="UnsupportedStatement"/>.
    /// </summary>
    /// <param name="verb">CREATE, ALTER or DROP, in upper case.</param>
    /// <param name="objectWord">The word after the verb, as the user wrote it.</param>
    private static CamusDBException ObjectStatementError(string verb, string? objectWord)
    {
        string? guidance = (verb, objectWord?.ToLowerInvariant()) switch
        {
            (_, "extension") => ExtensionGuidance,
            ("CREATE", "function") => FunctionGuidance,
            ("ALTER", "function") => AlterFunctionGuidance,
            ("DROP", "function") => DropFunctionGuidance,
            ("CREATE", "procedure") => ProcedureGuidance,
            ("ALTER", "procedure") => AlterProcedureGuidance,
            ("DROP", "procedure") => DropProcedureGuidance,
            ("CREATE", "trigger") => CreateTriggerGuidance,
            ("DROP", "trigger") => DropTriggerGuidance,
            _ => null
        };

        if (guidance is null)
            return UnsupportedStatement(verb + " " + objectWord);

        return new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);
    }

    /// <summary>
    /// The action of a statement of one plain word, such as <c>VACUUM</c>. No CamusDB statement is one
    /// plain word, so it always throws <see cref="StatementWordError"/>: a lone FLUSH or CALL gets the
    /// form of its statement, and any other word is an unsupported statement. It returns a node type
    /// only so the grammar action can assign it.
    /// </summary>
    private static NodeAst RefuseOneWordStatement(string? word) => throw StatementWordError(word);

    /// <summary>
    /// Validates the word that opens a <c>FLUSH</c> statement. FLUSH is a plain identifier, and a
    /// statement of two plain words matches the FLUSH SESSIONS production, so a statement such as
    /// SAVEPOINT sp1 or LISTEN ch reaches this action. Only a statement that starts with FLUSH gets
    /// the FLUSH form. Any other first word gets <see cref="StatementWordError"/>.
    /// </summary>
    private static void RequireFlushWord(string? word) => RequireStatementWord(word, "flush");

    /// <summary>
    /// The <see cref="NodeType.OnConflict"/> node of <c>UPSERT INTO t …</c>, after checking that the
    /// statement's first word is UPSERT. UPSERT is a plain identifier, so a statement such as
    /// <c>REPLACE INTO t …</c> reaches this action and gets <see cref="StatementWordError"/>.
    /// </summary>
    private static NodeAst UpsertClause(string? word)
    {
        RequireStatementWord(word, "upsert");

        return new NodeAst(NodeType.OnConflict, null, null, null, null, null, null, null, OnConflictUpsert);
    }

    /// <summary>The <see cref="NodeAst.yytext"/> of an <see cref="NodeType.OnConflict"/> node for DO NOTHING.</summary>
    internal const string OnConflictNothing = "nothing";

    /// <summary>The <see cref="NodeAst.yytext"/> of an <see cref="NodeType.OnConflict"/> node for DO UPDATE.</summary>
    internal const string OnConflictUpdate = "update";

    /// <summary>The <see cref="NodeAst.yytext"/> of the <see cref="NodeType.OnConflict"/> node of an UPSERT.</summary>
    internal const string OnConflictUpsert = "upsert";

    /// <summary>
    /// Joins the target and the action of an <c>ON CONFLICT</c> clause into one
    /// <see cref="NodeType.OnConflict"/> node, after checking the CONFLICT word. DO UPDATE without a
    /// target is refused here, as PostgreSQL refuses it: without an arbiter index the statement cannot
    /// say which stored row the SET list changes.
    /// </summary>
    private static NodeAst OnConflictClause(string? conflictWord, NodeAst? target, NodeAst action)
    {
        if (!string.Equals(conflictWord, "conflict", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "Expected: ON CONFLICT after the INSERT row source, got 'ON " + conflictWord + "'");

        if (target is null && action.yytext == OnConflictUpdate)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "ON CONFLICT DO UPDATE requires a conflict target: a column list such as ON CONFLICT (id), or ON CONFLICT ON CONSTRAINT <name>");

        return new NodeAst(NodeType.OnConflict, target, action.rightAst, action.extendedOne, null, null, null, null, action.yytext);
    }

    /// <summary>The action part of <c>ON CONFLICT … DO NOTHING</c>, after checking the two plain words.</summary>
    private static NodeAst ConflictDoNothing(string? doWord, string? nothingWord)
    {
        if (!string.Equals(doWord, "do", StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(nothingWord, "nothing", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "Expected: DO NOTHING or DO UPDATE SET ..., got '" + doWord + " " + nothingWord + "'");

        return new NodeAst(NodeType.OnConflict, null, null, null, null, null, null, null, OnConflictNothing);
    }

    /// <summary>The action part of <c>ON CONFLICT … DO UPDATE SET … [WHERE …]</c>, after checking the DO word.</summary>
    private static NodeAst ConflictDoUpdate(string? doWord, NodeAst setList, NodeAst? where)
    {
        if (!string.Equals(doWord, "do", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "Expected: DO UPDATE SET ..., got '" + doWord + " UPDATE'");

        return new NodeAst(NodeType.OnConflict, null, setList, where, null, null, null, null, OnConflictUpdate);
    }

    private const string CreateTriggerGuidance =
        "Expected: CREATE TRIGGER <name> ON <table> {BEFORE|AFTER} {INSERT|UPDATE|DELETE}[, ...] " +
        "{EXTERNAL NAME '<Namespace.Type>' | LANGUAGE csharp AS $$ <body> $$}";

    private const string DropTriggerGuidance = "Expected: DROP TRIGGER <name> ON <table>";

    /// <summary>
    /// Builds a <see cref="NodeType.CreateTrigger"/> node after checking the plain-identifier words
    /// (TRIGGER, BEFORE or AFTER, EXTERNAL NAME) and refusing a repeated event. The timing travels
    /// in <c>yytext</c> ("before" or "after"), the comma-joined events in <c>extendedOne.yytext</c>,
    /// and the EXTERNAL NAME string literal in <c>extendedTwo</c>, still quoted as the user wrote it.
    /// </summary>
    private static NodeAst CreateTriggerStatement(
        string? triggerWord, NodeAst name, NodeAst table, string? timing, string events,
        string? externalWord, string? nameWord, NodeAst externalName)
    {
        const string guidance =
            "Expected: CREATE TRIGGER <name> ON <table> {BEFORE|AFTER} {INSERT|UPDATE|DELETE}[, ...] EXTERNAL NAME '<Namespace.Type>'";

        if (!string.Equals(triggerWord, "trigger", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("CREATE", triggerWord);

        if (!string.Equals(externalWord, "external", StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(nameWord, "name", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);

        string normalizedTiming;
        if (string.Equals(timing, "before", StringComparison.OrdinalIgnoreCase))
            normalizedTiming = "before";
        else if (string.Equals(timing, "after", StringComparison.OrdinalIgnoreCase))
            normalizedTiming = "after";
        else
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);

        string[] parts = events.Split(',');
        if (parts.Distinct(StringComparer.Ordinal).Count() != parts.Length)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "CREATE TRIGGER names an event more than once");

        NodeAst eventNode = new(NodeType.String, null, null, null, null, null, null, null, events);
        return new NodeAst(NodeType.CreateTrigger, name, table, eventNode, externalName, null, null, null, normalizedTiming);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.CreateTrigger"/> node for the inline form, <c>LANGUAGE csharp AS
    /// $$ body $$</c>: the same node as the DLL form, with the body as a <see cref="NodeType.FunctionBody"/>
    /// node in <c>extendedTwo</c> in place of the EXTERNAL NAME literal, and the language as an
    /// identifier node in <c>extendedThree</c>. The executor tells the two forms apart by the node type
    /// of <c>extendedTwo</c>.
    /// </summary>
    private static NodeAst CreateInlineTriggerStatement(
        string? triggerWord, NodeAst name, NodeAst table, string? timing, string events,
        string? languageWord, string? language, string? body)
    {
        const string guidance =
            "Expected: CREATE TRIGGER <name> ON <table> {BEFORE|AFTER} {INSERT|UPDATE|DELETE}[, ...] LANGUAGE csharp AS $$ <body> $$";

        if (!string.Equals(triggerWord, "trigger", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("CREATE", triggerWord);

        if (!string.Equals(languageWord, "language", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);

        if (!string.Equals(language, "csharp", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"The language '{language}' is not supported; the only language is csharp");

        string normalizedTiming;
        if (string.Equals(timing, "before", StringComparison.OrdinalIgnoreCase))
            normalizedTiming = "before";
        else if (string.Equals(timing, "after", StringComparison.OrdinalIgnoreCase))
            normalizedTiming = "after";
        else
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, guidance);

        string[] parts = events.Split(',');
        if (parts.Distinct(StringComparer.Ordinal).Count() != parts.Length)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "CREATE TRIGGER names an event more than once");

        NodeAst eventNode = new(NodeType.String, null, null, null, null, null, null, null, events);
        NodeAst bodyNode = new(NodeType.FunctionBody, null, null, null, null, null, null, null, body ?? "");
        NodeAst languageNode = new(NodeType.Identifier, null, null, null, null, null, null, null, language);
        return new NodeAst(NodeType.CreateTrigger, name, table, eventNode, bodyNode, languageNode, null, null, normalizedTiming);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.DropTrigger"/> node after checking the word TRIGGER. Another word,
    /// as in <c>DROP POLICY p ON t</c>, gets <see cref="ObjectStatementError"/>.
    /// </summary>
    private static NodeAst DropTriggerStatement(string? triggerWord, NodeAst name, NodeAst table)
    {
        if (!string.Equals(triggerWord, "trigger", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("DROP", triggerWord);

        return new NodeAst(NodeType.DropTrigger, name, table, null, null, null, null, null, null);
    }

    private const string ExtensionGuidance =
        "Expected: CREATE EXTENSION [IF NOT EXISTS] <name> [VERSION '<version>'], ALTER EXTENSION <name> UPDATE [TO '<version>'] or DROP EXTENSION [IF EXISTS] <name>";

    /// <summary>
    /// Builds a <see cref="NodeType.CreateExtension"/> node after checking the plain-identifier words
    /// EXTENSION and VERSION. <c>leftAst</c> is the extension name and <c>rightAst</c> the version
    /// string literal, still quoted, or null when the statement names no version. <c>yytext</c> is
    /// "if not exists" for the IF NOT EXISTS form. This production takes <c>CREATE &lt;word&gt;
    /// &lt;name&gt;</c> for any word, so <c>CREATE SCHEMA s1</c> reaches it and gets
    /// <see cref="ObjectStatementError"/>.
    /// </summary>
    private static NodeAst CreateExtensionStatement(string? extensionWord, NodeAst name, string? versionWord, NodeAst? version, bool ifNotExists)
    {
        if (!string.Equals(extensionWord, "extension", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("CREATE", extensionWord);

        if (version is not null && !string.Equals(versionWord, "version", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, ExtensionGuidance);

        return new NodeAst(NodeType.CreateExtension, name, version, null, null, null, null, null, ifNotExists ? "if not exists" : null);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.AlterExtensionUpdate"/> node after checking the word EXTENSION.
    /// <c>rightAst</c> is the target version literal, or null for the highest loaded version.
    /// </summary>
    private static NodeAst AlterExtensionStatement(string? extensionWord, NodeAst name, NodeAst? version)
    {
        if (!string.Equals(extensionWord, "extension", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("ALTER", extensionWord);

        return new NodeAst(NodeType.AlterExtensionUpdate, name, version, null, null, null, null, null, null);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.DropExtension"/> node for the word EXTENSION, a
    /// <see cref="NodeType.DropFunction"/> node for the word FUNCTION, or a
    /// <see cref="NodeType.DropProcedure"/> node for the word PROCEDURE: the three statements have the same
    /// tokens, so one production parses all of them. <c>yytext</c> is "if exists" for the IF EXISTS form.
    /// Any other word, as in <c>DROP SCHEMA s1</c>, gets <see cref="ObjectStatementError"/>.
    /// </summary>
    private static NodeAst DropExtensionStatement(string? word, NodeAst name, bool ifExists)
    {
        if (string.Equals(word, "function", StringComparison.OrdinalIgnoreCase))
            return new NodeAst(NodeType.DropFunction, name, null, null, null, null, null, null, ifExists ? "if exists" : null);

        if (string.Equals(word, "procedure", StringComparison.OrdinalIgnoreCase))
            return new NodeAst(NodeType.DropProcedure, name, null, null, null, null, null, null, ifExists ? "if exists" : null);

        if (!string.Equals(word, "extension", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("DROP", word);

        return new NodeAst(NodeType.DropExtension, name, null, null, null, null, null, null, ifExists ? "if exists" : null);
    }

    private const string FunctionGuidance =
        "Expected: CREATE [OR REPLACE] FUNCTION <name>([<parameter> <type>, ...]) RETURNS <type> " +
        "[RETURNS NULL ON NULL INPUT | CALLED ON NULL INPUT] LANGUAGE csharp AS $$ <body> $$";

    private const string AlterFunctionGuidance = "Expected: ALTER FUNCTION <name> OWNER TO <user>";

    private const string DropFunctionGuidance = "Expected: DROP FUNCTION [IF EXISTS] <name>";

    private const string ProcedureGuidance =
        "Expected: CREATE [OR REPLACE] PROCEDURE <name>([<parameter> <type>, ...]) LANGUAGE csharp AS $$ <body> $$";

    private const string AlterProcedureGuidance = "Expected: ALTER PROCEDURE <name> OWNER TO <user>";

    private const string DropProcedureGuidance = "Expected: DROP PROCEDURE [IF EXISTS] <name>";

    /// <summary>The <c>yytext</c> of a <see cref="NodeType.CreateFunction"/> node whose body is called with NULL arguments.</summary>
    internal const string FunctionCalledOnNull = "called";

    /// <summary>
    /// Builds a <see cref="NodeType.CreateFunction"/> or <see cref="NodeType.CreateOrReplaceFunction"/>
    /// node after checking the plain-identifier words FUNCTION and REPLACE. <paramref name="returns"/>
    /// is the node <see cref="FunctionReturns"/> built: its slots move into the statement node.
    /// </summary>
    private static NodeAst CreateFunctionStatement(
        string? functionWord, string? replaceWord, NodeAst name, NodeAst? parameters, NodeAst returns, string? body)
    {
        if (string.Equals(functionWord, "procedure", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, ProcedureGuidance + "; a procedure returns nothing, so it has no RETURNS clause");

        if (!string.Equals(functionWord, "function", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("CREATE", functionWord);

        if (replaceWord is not null && !string.Equals(replaceWord, "replace", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, FunctionGuidance);

        NodeAst bodyNode = new(NodeType.FunctionBody, null, null, null, null, null, null, null, body ?? "");

        return new NodeAst(
            replaceWord is null ? NodeType.CreateFunction : NodeType.CreateOrReplaceFunction,
            name, parameters, returns.leftAst, bodyNode, returns.rightAst, null, null, returns.yytext);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.CreateProcedure"/> or <see cref="NodeType.CreateOrReplaceProcedure"/> node
    /// after checking the plain-identifier words PROCEDURE, REPLACE and LANGUAGE. A <c>CREATE FUNCTION</c>
    /// with no RETURNS clause has the same tokens and gets the form of its own statement.
    /// </summary>
    private static NodeAst CreateProcedureStatement(
        string? procedureWord, string? replaceWord, NodeAst name, NodeAst? parameters, string? languageWord, string? language, string? body)
    {
        if (!string.Equals(procedureWord, "procedure", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("CREATE", procedureWord);

        if ((replaceWord is not null && !string.Equals(replaceWord, "replace", StringComparison.OrdinalIgnoreCase)) ||
            !string.Equals(languageWord, "language", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, ProcedureGuidance);

        NodeAst bodyNode = new(NodeType.FunctionBody, null, null, null, null, null, null, null, body ?? "");
        NodeAst languageNode = new(NodeType.Identifier, null, null, null, null, null, null, null, language);

        return new NodeAst(
            replaceWord is null ? NodeType.CreateProcedure : NodeType.CreateOrReplaceProcedure,
            name, parameters, null, bodyNode, languageNode, null, null, null);
    }

    /// <summary>
    /// Checks the words of the clauses between the parameter list and <c>AS</c>, and returns a holder
    /// node: <c>leftAst</c> = the result type, <c>rightAst</c> = an identifier node with the language
    /// name, <c>yytext</c> = <see cref="FunctionCalledOnNull"/> for <c>CALLED ON NULL INPUT</c>.
    /// <paramref name="nullWord"/> is the first word of the NULL rule (RETURNS or CALLED), or null when
    /// the statement has none; the tokens NULL and ON between it and INPUT are checked by the grammar.
    /// </summary>
    private static NodeAst FunctionReturns(
        string? returnsWord, NodeAst type, string? nullWord, string? inputWord, string? languageWord, string? language)
    {
        if (!string.Equals(returnsWord, "returns", StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(languageWord, "language", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, FunctionGuidance);

        string? nullRule = null;

        if (nullWord is not null)
        {
            if (!string.Equals(inputWord, "input", StringComparison.OrdinalIgnoreCase))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, FunctionGuidance);

            if (string.Equals(nullWord, "called", StringComparison.OrdinalIgnoreCase))
                nullRule = FunctionCalledOnNull;
            else if (!string.Equals(nullWord, "returns", StringComparison.OrdinalIgnoreCase))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, FunctionGuidance);
        }

        NodeAst languageNode = new(NodeType.Identifier, null, null, null, null, null, null, null, language);
        return new NodeAst(NodeType.FunctionParameterList, type, languageNode, null, null, null, null, null, nullRule);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.AlterFunctionOwnerTo"/> or a <see cref="NodeType.AlterProcedureOwnerTo"/>
    /// node after checking the words FUNCTION or PROCEDURE, and OWNER. Another word after ALTER, as in <c>ALTER SCHEMA s OWNER TO u</c>, gets
    /// <see cref="ObjectStatementError"/>.
    /// </summary>
    private static NodeAst AlterFunctionOwnerStatement(string? word, NodeAst name, string? ownerWord, NodeAst owner)
    {
        bool procedure = string.Equals(word, "procedure", StringComparison.OrdinalIgnoreCase);

        if (!procedure && !string.Equals(word, "function", StringComparison.OrdinalIgnoreCase))
            throw ObjectStatementError("ALTER", word);

        if (!string.Equals(ownerWord, "owner", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, procedure ? AlterProcedureGuidance : AlterFunctionGuidance);

        return new NodeAst(procedure ? NodeType.AlterProcedureOwnerTo : NodeType.AlterFunctionOwnerTo, name, owner, null, null, null, null, null, null);
    }

    /// <summary>
    /// Builds a <see cref="NodeType.ShowCreateFunction"/> or a <see cref="NodeType.ShowCreateProcedure"/> node
    /// after checking the word FUNCTION or PROCEDURE.
    /// </summary>
    private static NodeAst ShowCreateFunctionStatement(string? word, NodeAst name)
    {
        if (string.Equals(word, "procedure", StringComparison.OrdinalIgnoreCase))
            return new NodeAst(NodeType.ShowCreateProcedure, name, null, null, null, null, null, null, null);

        if (!string.Equals(word, "function", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Expected: SHOW CREATE TABLE, SHOW CREATE VIEW, SHOW CREATE MATERIALIZED VIEW, SHOW CREATE SEQUENCE, SHOW CREATE FUNCTION or SHOW CREATE PROCEDURE");

        return new NodeAst(NodeType.ShowCreateFunction, name, null, null, null, null, null, null, null);
    }

    /// <summary>Builds a <see cref="NodeType.ShowCreateTrigger"/> node after checking the word TRIGGER.</summary>
    private static NodeAst ShowCreateTriggerStatement(string? triggerWord, NodeAst name, NodeAst table)
    {
        if (!string.Equals(triggerWord, "trigger", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Expected: SHOW CREATE TRIGGER <name> ON <table>");

        return new NodeAst(NodeType.ShowCreateTrigger, name, table, null, null, null, null, null, null);
    }

    /// <summary>Builds a <see cref="NodeType.ShowTriggers"/> node for one table after checking the word TRIGGERS.</summary>
    private static NodeAst ShowTriggersOnStatement(string? triggersWord, NodeAst table)
    {
        if (!string.Equals(triggersWord, "triggers", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Expected: SHOW TRIGGERS [ON <table>]");

        return new NodeAst(NodeType.ShowTriggers, table, null, null, null, null, null, null, null);
    }


    /// <summary>
    /// Builds a <see cref="NodeType.Call"/> node after checking the word CALL. <c>leftAst</c> is the
    /// procedure name identifier and <c>rightAst</c> the argument list, null for no arguments. Any
    /// statement of the shape <c>&lt;word&gt; &lt;word&gt;(...)</c> reaches this action, so a first
    /// word other than CALL, as in <c>EXECUTE p1(1)</c>, gets <see cref="StatementWordError"/>.
    /// </summary>
    private static NodeAst CallStatement(string? callWord, string? procedure, NodeAst? arguments)
    {
        RequireStatementWord(callWord, "call");

        NodeAst name = new(NodeType.Identifier, null, null, null, null, null, null, null, procedure);
        return new NodeAst(NodeType.Call, name, arguments, null, null, null, null, null, null);
    }

    /// <summary>The text an add-index node carries when the index is a GIN (inverted) index.</summary>
    internal const string GinIndexMethod = "gin";

    /// <summary>
    /// Checks <c>USING &lt;method&gt;</c> of CREATE INDEX and returns the node text: <see cref="GinIndexMethod"/>
    /// for <c>gin</c>, null for <c>btree</c> (the ordered index every other CREATE INDEX builds). An
    /// operator class is accepted only on a GIN index (see <see cref="OperatorClassColumn"/>).
    /// </summary>
    private static string? IndexMethod(string? method, NodeAst columns)
    {
        if (string.Equals(method, "gin", StringComparison.OrdinalIgnoreCase))
            return GinIndexMethod;

        if (string.Equals(method, "btree", StringComparison.OrdinalIgnoreCase))
        {
            if (HasOperatorClass(columns))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "an operator class is only supported on a GIN index");
            return null;
        }

        throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported,
            $"index method '{method}' is not supported; use btree (the default) or gin");
    }

    /// <summary>The word before INDEX in CREATE INVERTED INDEX and the inline INVERTED INDEX form.</summary>
    private static string InvertedIndexWord(string? word) =>
        string.Equals(word, "inverted", StringComparison.OrdinalIgnoreCase)
            ? GinIndexMethod
            : throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Syntax error: unexpected '{word}' before INDEX");

    /// <summary>
    /// An index column with an operator class (<c>doc jsonb_path_ops</c>). The two jsonb classes are
    /// accepted for script compatibility and build the same GIN index, so the class is not kept.
    /// </summary>
    private static NodeAst OperatorClassColumn(NodeAst column, string? operatorClass)
    {
        if (!string.Equals(operatorClass, "jsonb_ops", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(operatorClass, "jsonb_path_ops", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported,
                $"operator class '{operatorClass}' is not supported; use jsonb_ops or jsonb_path_ops");

        return new NodeAst(NodeType.IndexIdentifierAsc, column, null, null, null, null, null, null, "opclass");
    }

    private static bool HasOperatorClass(NodeAst? columns)
    {
        NodeAst? node = columns;
        while (node is not null)
        {
            if (node.nodeType == NodeType.IndexIdentifierList)
            {
                if (HasOperatorClass(node.rightAst))
                    return true;
                node = node.leftAst;
                continue;
            }

            return node.nodeType == NodeType.IndexIdentifierAsc && node.yytext == "opclass";
        }

        return false;
    }

    /// <summary>
    /// Builds a column definition whose type is written as a plain identifier rather than a type
    /// token: SERIAL / BIGSERIAL (int64 plus an identity) or JSONB / JSON.
    /// </summary>
    /// <remarks>
    /// The words are identifiers so they stay usable as table and column names, which means every
    /// mistyped type name — <c>varchar</c>, <c>text</c>, <c>int</c> — also lands here. The message
    /// therefore names the accepted words rather than only rejecting the word, because the parser
    /// cannot tell the two mistakes apart.
    /// </remarks>
    private static NodeAst ColumnFromTypeWord(NodeAst name, string? word, NodeAst? constraints)
    {
        if (string.Equals(word, "serial", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(word, "bigserial", StringComparison.OrdinalIgnoreCase))
        {
            NodeAst identity = constraints is null
                ? NodeAst.ConstraintIdentityByDefault
                : new(NodeType.CreateTableFieldConstraintList, constraints, NodeAst.ConstraintIdentityByDefault, null, null, null, null, null, null);

            return new(NodeType.CreateTableItem, name, NodeAst.TypeInteger64, identity, null, null, null, null, null);
        }

        return new(NodeType.CreateTableItem, name, TypeFromWord(word), constraints, null, null, null, null, null);
    }

    /// <summary>
    /// The type node for a type name written as a plain identifier: <c>jsonb</c>, its alias
    /// <c>json</c>, or <c>bigint</c>. Used by column definitions, ADD COLUMN and the
    /// <c>JSONB '…'</c> typed literal.
    /// </summary>
    private static NodeAst TypeFromWord(string? word)
    {
        if (string.Equals(word, "jsonb", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(word, "json", StringComparison.OrdinalIgnoreCase))
            return NodeAst.TypeJsonb;

        if (string.Equals(word, "bigint", StringComparison.OrdinalIgnoreCase))
            return NodeAst.TypeInteger64;

        if (string.Equals(word, "interval", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "'interval' is not a column type: an interval is a value of an expression only, and a table cannot store it. " +
                "Store the text form in a string column, or the parts in integer columns.");

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"'{word}' is not a column type. Use one of the declared types, JSONB for a JSON document, " +
            "or SERIAL for an auto-numbered int64 column.");
    }

    /// <summary>
    /// The typed literal <c>word '…'</c>, such as <c>JSONB '{"a": 1}'</c>: a cast of the text to the type
    /// that <see cref="TypeFromWord"/> names. BOTH, LEADING and TRAILING get their own error. The lexer
    /// reads them as the side of TRIM only right after <c>TRIM(</c>, so here the TRIM form was written
    /// in a way the lexer does not read, such as with a comment between TRIM and its parenthesis, or
    /// outside TRIM. A message about column types would hide that.
    /// </summary>
    private static NodeAst IdentifierTypedLiteral(string? word, NodeAst text)
    {
        if (TrimCall.IsSide(word))
        {
            string side = word!.ToUpperInvariant();
            throw new CamusDBException(
                CamusDBErrorCodes.SqlSyntaxError,
                $"{side} is valid only right after TRIM(, as in TRIM({side} 'x' FROM value). " +
                $"The same call is {TrimCall.FunctionFor(word)}(value, 'x')");
        }

        return new NodeAst(NodeType.ExprCast, text, TypeFromWord(word), null, null, null, null, null, null);
    }

    /// <summary>
    /// Builds the call for <c>name(first FROM source)</c> and <c>name(FROM source)</c>. Two functions take
    /// this form: EXTRACT, whose first operand is a field name (<see cref="ExtractCall"/>), and TRIM, whose
    /// first operand is the set of characters to remove from both sides (<see cref="TrimCall"/>). Neither
    /// name is a keyword, so the grammar rule matches any name and every other name is refused here.
    /// </summary>
    private static NodeAst FromArgumentCall(NodeAst name, NodeAst? first, NodeAst source)
    {
        if (string.Equals(name.yytext, ExtractCall.FunctionName, StringComparison.OrdinalIgnoreCase))
            return ExtractCall.Build(name, first, source);

        if (string.Equals(name.yytext, TrimCall.FunctionName, StringComparison.OrdinalIgnoreCase))
            return TrimCall.Build(null, first, source);

        throw new CamusDBException(
            CamusDBErrorCodes.SqlSyntaxError,
            $"FROM is not valid in the arguments of '{name.yytext}'. Only EXTRACT(field FROM value) " +
            "and TRIM([BOTH | LEADING | TRAILING] [characters] FROM value) take this form");
    }

    /// <summary>
    /// The type node of the interval type: an <see cref="NodeType.Identifier"/> node, the node that
    /// <c>CAST(x AS interval)</c> builds. An interval is an expression value only, so there is no type
    /// token, and <see cref="TypeFromWord"/> refuses the word for a column.
    /// </summary>
    private static NodeAst IntervalTypeNode() =>
        new(NodeType.Identifier, null, null, null, null, null, null, null, "interval");

    /// <summary>
    /// <c>INTERVAL amount unit</c>: the SQL-standard form <c>INTERVAL '3' HOUR</c> and the MySQL form
    /// <c>INTERVAL 3 HOUR</c>. A string amount becomes the cast of <c>'3 hour'</c>, so the interval
    /// parser reads the number and the unit together. A number or a parameter becomes
    /// <c>amount * CAST('1 hour' AS interval)</c>, so the amount can come from a parameter. The forms
    /// use only nodes that exist already, so a view body renders and parses back with no new syntax.
    /// </summary>
    private static NodeAst IntervalWithUnit(NodeAst amount, string? unit)
    {
        if (unit is null || !CommandsExecutor.Models.IntervalMath.TryParseUnit(unit, out _))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"'{unit}' is not an interval unit");

        string unitWord = unit.ToLowerInvariant();

        if (amount.nodeType == NodeType.String)
        {
            string text = SqlStringLiteral.Decode(amount.yytext!).Trim();
            NodeAst combined = new(NodeType.String, null, null, null, null, null, null, null, SqlStringLiteral.Quote(text + " " + unitWord));
            return new(NodeType.ExprCast, combined, IntervalTypeNode(), null, null, null, null, null, null);
        }

        NodeAst oneUnit = new(NodeType.String, null, null, null, null, null, null, null, SqlStringLiteral.Quote("1 " + unitWord));
        NodeAst perUnit = new(NodeType.ExprCast, oneUnit, IntervalTypeNode(), null, null, null, null, null, null);
        return new(NodeType.ExprMult, amount, perUnit, null, null, null, null, null, null);
    }

    /// <summary>
    /// The element type of <c>ARRAY(word)</c> for a type written as a plain identifier. Only
    /// <c>bigint</c>: a jsonb value is never an array element, so the JSON words stay refused here.
    /// </summary>
    private static NodeAst ArrayElementTypeFromWord(string? word)
    {
        if (string.Equals(word, "bigint", StringComparison.OrdinalIgnoreCase))
            return NodeAst.TypeInteger64;

        throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"'{word}' is not an array element type.");
    }

    /// <summary>
    /// One clause of a foreign key: <c>ON DELETE</c>, <c>ON UPDATE</c>, <c>MATCH</c>,
    /// <c>[NOT] DEFERRABLE</c> or <c>INITIALLY</c>. The node's text is <c>kind:value</c>, for example
    /// <c>on_delete:cascade</c>, so the executor reads every clause the same way whether it came from
    /// the column-level or the table-level form.
    /// </summary>
    /// <remarks>
    /// The parser only checks that the words form a clause. Whether CamusDB supports the clause is
    /// the executor's decision, so an unsupported but well-formed clause gets a clear "not supported"
    /// error rather than a syntax error.
    /// </remarks>
    private static NodeAst ForeignKeyOption(string kind, string value) =>
        new(NodeType.ForeignKeyOption, null, null, null, null, null, null, null, kind + ":" + value);

    /// <summary>The single-word referential actions. NO ACTION, SET NULL and SET DEFAULT have their own tokens.</summary>
    private static string ForeignKeyActionWord(string? word)
    {
        if (string.Equals(word, "restrict", StringComparison.OrdinalIgnoreCase))
            return "restrict";

        if (string.Equals(word, "cascade", StringComparison.OrdinalIgnoreCase))
            return "cascade";

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Expected NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT, got '{word}'");
    }

    /// <summary>
    /// The single-word action of <c>ON UPDATE</c>. MySQL's column clause <c>ON UPDATE CURRENT_TIMESTAMP</c>
    /// sets a column on each update. The column-level constraint list reads <c>ON UPDATE</c> as a
    /// foreign-key clause, so that clause reaches this action. The CURRENT_TIMESTAMP family of words
    /// can never be a referential action, so they get an error about the MySQL clause and the trigger
    /// that replaces it. Any other word goes to <see cref="ForeignKeyActionWord"/>.
    /// </summary>
    private static string ForeignKeyUpdateActionWord(string? word)
    {
        string? lower = word?.ToLowerInvariant();

        if (lower is "current_timestamp" or "localtimestamp" or "localtime" or "now")
            throw new CamusDBException(
                CamusDBErrorCodes.SqlSyntaxError,
                $"ON UPDATE {word!.ToUpperInvariant()} is not supported: a column has no ON UPDATE clause, and " +
                "ON UPDATE is valid only as a foreign-key action after REFERENCES. Use a BEFORE UPDATE trigger " +
                "to set the column on each update");

        return ForeignKeyActionWord(word);
    }

    /// <summary><c>MATCH SIMPLE | FULL | PARTIAL</c>, matched as two plain identifiers.</summary>
    private static NodeAst ForeignKeyMatchOption(string? first, string? second)
    {
        if (!string.Equals(first, "match", StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Expected a foreign key clause, got '{first} {second}'");

        string? kind = second?.ToLowerInvariant();

        if (kind is not ("simple" or "full" or "partial"))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Expected MATCH SIMPLE, MATCH FULL or MATCH PARTIAL, got 'MATCH {second}'");

        return ForeignKeyOption("match", kind);
    }

    /// <summary><c>INITIALLY DEFERRED | IMMEDIATE</c>.</summary>
    private static NodeAst ForeignKeyInitiallyOption(string? word)
    {
        string? kind = word?.ToLowerInvariant();

        if (kind is not ("deferred" or "immediate"))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Expected INITIALLY DEFERRED or INITIALLY IMMEDIATE, got 'INITIALLY {word}'");

        return ForeignKeyOption("initially", kind);
    }

    /// <summary>
    /// Builds the AST of <c>DROP INDEX [IF EXISTS] &lt;table&gt;.&lt;index&gt;</c>: the same shape as
    /// <c>ALTER TABLE &lt;table&gt; DROP INDEX &lt;index&gt;</c> (<c>leftAst</c> = table, <c>rightAst</c> =
    /// index). The grammar's qualified identifier joins its parts with a dot, so the split happens here.
    /// A bare name is refused: index names are unique per table only, and there is no per-database
    /// index registry to resolve one against. A name with two dots is refused as well.
    /// </summary>
    /// <remarks>
    /// The split is on the joined text, so a quoted table name that contains a dot cannot use this form;
    /// <c>DROP INDEX &lt;index&gt; ON &lt;table&gt;</c> covers it. <c>COMMENT ON INDEX</c> has the same limit.
    /// </remarks>
    private static NodeAst DropIndexQualified(NodeType nodeType, string? qualifiedName)
    {
        string name = qualifiedName ?? "";
        int dot = name.IndexOf('.');

        if (dot <= 0 || dot == name.Length - 1 || name.IndexOf('.', dot + 1) >= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"DROP INDEX requires a table: use DROP INDEX <index> ON <table> or DROP INDEX <table>.<index>, got '{name}'");

        NodeAst table = new(
            NodeType.Identifier, null, null, null, null, null, null, null,
            name[..dot]);

        NodeAst index = new(
            NodeType.Identifier, null, null, null, null, null, null, null,
            name[(dot + 1)..]);

        return new NodeAst(nodeType, table, index, null, null, null, null, null, null);
    }

    /// <summary>
    /// Splits the single <c>table@index</c> token the scanner produced into the relation name and
    /// the index name. The scanner matches the pair as one token so the '@' is never seen as a bind
    /// placeholder; the split belongs here because the token's text is the only place both halves
    /// survive. The scanner's pattern guarantees exactly one '@' with an identifier on each side.
    /// </summary>
    /// <param name="qualifiedName">The token text, e.g. <c>users@users_pkey</c>.</param>
    /// <param name="forRowValues">The FOR ROW value list, or null for the all-spans form.</param>
    private static NodeAst QualifiedIndexRanges(string qualifiedName, NodeAst? forRowValues)
    {
        int separator = qualifiedName.IndexOf('@');

        NodeAst relation = new(
            NodeType.Identifier, null, null, null, null, null, null, null,
            qualifiedName[..separator]);

        NodeAst index = new(
            NodeType.Identifier, null, null, null, null, null, null, null,
            qualifiedName[(separator + 1)..]);

        return new NodeAst(NodeType.ShowRanges, relation, index, forRowValues, null, null, null, null, null);
    }
}
