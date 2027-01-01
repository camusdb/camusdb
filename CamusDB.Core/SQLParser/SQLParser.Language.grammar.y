%namespace CamusDB.Core.SQLParser
%partial
%parsertype sqlParser
%nolocations
%visibility internal
%tokentype Token

%union { 
        public NodeAst n;
        public string s;
}

%start list
%visibility internal

/* Set operations bind looser than every expression operator, which never meets them anyway. INTERSECT
   binds tighter than UNION and EXCEPT, and UNION and EXCEPT share one level and group left to right,
   as in PostgreSQL: `a UNION b INTERSECT c` is `a UNION (b INTERSECT c)`, and `a EXCEPT b EXCEPT c` is
   `(a EXCEPT b) EXCEPT c`. */
%left TUNION TEXCEPT
%left TINTERSECT
%left TOR
%left TAND
/* The operators below follow the table of PostgreSQL, from NOT up to the arithmetic operators:
   IS, then the comparisons, then BETWEEN, IN and LIKE, then every other operator. So `1 + 1 IS NULL` is
   `(1 + 1) IS NULL`, `a = b IS NULL` is `(a = b) IS NULL`, `a = b IN (1)` is `a = (b IN (1))`,
   `a LIKE b = c` is `(a LIKE b) = c`, and `NOT a IS NULL` is `NOT (a IS NULL)`.

   NOTPREFIX is a precedence name only, and the prefix rule of NOT carries it. The token TNOT has another
   place, on the level of LIKE, because after an operand NOT can only start NOT LIKE, NOT ILIKE, NOT IN or
   NOT BETWEEN. So `a = b NOT IN (1)` is `a = (b NOT IN (1))`, the same grouping as without the NOT, and
   `NOT a = b` is still `NOT (a = b)`. */
%right NOTPREFIX
%nonassoc TIS
/* The comparisons and the LIKE level do not chain, as in PostgreSQL: `a < b < c` and `a = b = c` are syntax
   errors, because no reader can say what they compare. Parentheses write either grouping. Non-associativity
   acts only where the parser can choose, so `x IN (1) IN (TRUE)` and a second BETWEEN still parse: the first
   predicate is complete at its closing token. */
%nonassoc TEQUALS TNOTEQUALS TLESSTHAN TGREATERTHAN TLESSTHANEQUALS TGREATERTHANEQUALS
%nonassoc TBETWEEN TIN TLIKE TILIKE TNOT
/* ESCAPE binds to the LIKE before it, so `x LIKE p ESCAPE e` shifts. It is not reserved: the identifier rule
   accepts it, so a column named escape keeps working, as in PostgreSQL. */
%nonassoc TESCAPE
/* The PostgreSQL "any other operator" level: above BETWEEN, IN and LIKE, below + and -. It holds
   concatenation, the binary bitwise operators, the regular expression operators and the jsonb operators, and
   they group left to right with each other. So `a || b = c` is `(a || b) = c`, `1 + 2 & 3` is `(1 + 2) & 3`,
   `a & b | c` is `(a & b) | c` and not the C rule that puts & above |, `a ~ b || c` is `(a ~ b) || c`,
   `doc ->> 'k' IS NULL` tests the extracted value, and `doc -> 0 + 1` is `doc -> (0 + 1)`. */
%left TCONCAT TBITAND TBITOR TBITXOR TSHIFTLEFT TSHIFTRIGHT TREGEXMATCH TREGEXIMATCH TREGEXNOTMATCH TREGEXNOTIMATCH TJSONFIELD TJSONFIELDTEXT TJSONPATH TJSONPATHTEXT TJSONCONTAINS TJSONCONTAINEDBY TJSONEXISTS TJSONEXISTSANY TJSONEXISTSALL TJSONDELETEPATH
%left TADD TMINUS
%left TMULT TDIV TMOD
/* Power binds tighter than the multiplying operators and below unary minus, and it groups to the left,
   as in PostgreSQL and not as in mathematics: `2 * 3 ^ 2` is 18, `-2 ^ 2` is 4, `2 ^ 3 ^ 2` is 64. */
%left TCARET
/* The qualified-name dot makes a.b one name. */
%left TDOT
/* Unary minus binds tighter than every binary operator and IS, as in PostgreSQL: `-a * b` is
   `(-a) * b` and `-a IS NULL` is `(-a) IS NULL`. It stays below the postfix cast and subscript, so
   `-x::int` negates the cast value. UMINUS is a precedence name only; no token carries it. */
%right UMINUS
/* The postfix operators bind tightest of all, as in PostgreSQL: `a + b::int` casts only b,
   `a + b[1]` subscripts only b, and `NOT x::bool` negates the cast value. Declaring them above every
   binary operator makes each such shift/reduce choice resolve to a shift. */
%left TCOLONCOLON LBRACKET
/* INTERVAL '3' HOUR: after INTERVAL and its text, an identifier is the unit, so the parser shifts it.
   A plain identifier can follow an expression in a few places (ON CONFLICT (a) WHERE p DO NOTHING), so
   the choice must be stated. TIDENTIFIER takes a precedence only for this choice: no other conflict
   has it as the lookahead. INTERVAL_TEXT is a precedence name only; no token carries it. */
%nonassoc INTERVAL_TEXT
%nonassoc TIDENTIFIER

%token TBYTESLIT LBRACKET RBRACKET TMOD TCOLONCOLON TINTERVAL
/* The opening TRIM(BOTH, TRIM(LEADING or TRIM(TRAILING of the SQL-standard TRIM form. Its value is the side
   in lowercase. The lexer returns it only when a value or FROM follows the side word. */
%token TTRIM_SPEC
%token TDIGIT TFLOAT TSTRING TIDENTIFIER TPLACEHOLDER LPAREN RPAREN TCOMMA TMULT TADD TMINUS TDIV TSELECT TFROM TWHERE 
%token TEQUALS TNOTEQUALS TLESSTHAN TGREATERTHAN TLESSTHANEQUALS TGREATERTHANEQUALS TAND TOR TORDER TBY TASC TDESC
%token TTRUE TFALSE TUPDATE TSET TDELETE TINSERT TINTO TVALUES TCREATE TTABLE TNOT TNULL
%token TTYPE_STRING TTYPE_INT64 TTYPE_FLOAT64 TTYPE_OBJECT_ID TTYPE_BOOL TCAST TINTEGER TDOUBLE
%token TTYPE_INT16 TTYPE_INT32 TTYPE_FLOAT32 TTYPE_BYTES TTYPE_DATE TTYPE_DATETIME TTYPE_UUID TTYPE_ARRAY TTYPE_NUMERIC
%token TPRIMARY TKEY TUNIQUE TINDEX TALTER TWADD TDROP TCOLUMN TESCAPED_IDENTIFIER TLIMIT TOFFSET TAS TGROUP TSHOW TCONSTRAINT TCHECK
%token TCOLUMNS TTABLES TDESCRIBE TDATABASES TDATABASE TAT LBRACE RBRACE TINDEXES TLIKE TILIKE TDEFAULT TIF TEXISTS TON TIN TIS
%token TREGEXMATCH TREGEXIMATCH TREGEXNOTMATCH TREGEXNOTIMATCH
%token TCONCAT TBITAND TBITOR TBITXOR TCARET TSHIFTLEFT TSHIFTRIGHT TSEMICOLON
%token TJSONFIELD TJSONFIELDTEXT TJSONPATH TJSONPATHTEXT TJSONCONTAINS TJSONCONTAINEDBY
%token TJSONEXISTS TJSONEXISTSANY TJSONEXISTSALL TJSONDELETEPATH
%token TBEGIN TSTART TTRANSACTION TROLLBACK TCOMMIT TJOIN TINNER TDOT THAVING TDISTINCT TBETWEEN TEXPLAIN
/* LEFT, RIGHT, OUTER and CROSS are reserved for the join forms, as they are in PostgreSQL. FULL and
   NATURAL are not: FULL is already a plain identifier that the foreign-key MATCH FULL clause
   validates in its parse action, and NATURAL has no join form here yet. USING is reserved, as in
   PostgreSQL, for DELETE ... USING: after the target of DELETE FROM a plain word could be the alias
   of the target or the start of the USING list, and one token of lookahead cannot tell them apart.
   LATERAL is reserved, as in PostgreSQL: before a parenthesis a plain word reads as a table function. */
%token TLEFT TRIGHT TOUTER TCROSS TUSING TLATERAL
%token TRENAME TTO TANALYZE TBRANCH TBRANCHES TANCESTORS TEVICT TFORCE TRELINK TORPHAN
%token TTRUNCATE TWITHOUT
%token TCASE TWHEN TTHEN TELSE TEND
%token TINCLUDE
/* UNION, INTERSECT and EXCEPT are reserved, as they are in PostgreSQL. ALL is not: it stays a plain
   identifier, validated in set_quantifier, so the quantifier `x = ALL (...)`, GRANT ALL, EVICT CACHE ALL
   and a column named all keep working. */
%token TUNION TINTERSECT TEXCEPT
%token TASOFSYSTEMTIME
%token TCOMMENT
%token TUSER TIDENTIFIED TWITH TGRANT TGRANTS TREVOKE TPRIVILEGES TFOR
%token TRESET
/* VIEW/VIEWS/MATERIALIZED/REFRESH are the only new reserved words for views. Every other word the
   view statements need — REPLACE, CASCADE, RESTRICT, CASCADED, LOCAL, OPTION, OWNER, CONCURRENTLY —
   is matched as a plain identifier and validated in the parse action, so each stays usable as a
   table or column name. "owner" in particular is already a column name in the test corpus. */
%token TVIEW TVIEWS TMATERIALIZED TREFRESH
/* SEQUENCE/SEQUENCES are the only new reserved words the sequence statements need, the same trade
   VIEW/VIEWS already made. Every option word — START, INCREMENT, MINVALUE, MAXVALUE, NO, CYCLE,
   CACHE, RESTART, OWNED, IDENTITY, GENERATED, ALWAYS, SERIAL, CONTINUE — is matched as a plain
   identifier and validated in the parse action, so each stays usable as a table name, a column
   name and an alias. */
%token TSEQUENCE TSEQUENCES
/* Foreign keys. REFERENCES, FOREIGN, DEFERRABLE and INITIALLY are reserved, as they are in
   PostgreSQL. NO ACTION is one token spanning two words, like AS OF SYSTEM TIME: a column-level
   "ON DELETE NO ACTION" may be followed by another column constraint that starts with a plain
   identifier (STORAGE, GENERATED, MATCH), and two separate identifier tokens there would make the
   grammar ambiguous. Every other word the clauses use (MATCH, SIMPLE, FULL, PARTIAL, RESTRICT,
   CASCADE, DEFERRED, IMMEDIATE) is a plain identifier validated in the parse action. */
%token TREFERENCES TFOREIGN TDEFERRABLE TINITIALLY TNOACTION
/* RETURNING is reserved, as it is in PostgreSQL: it ends an INSERT, an UPDATE or a DELETE and starts
   the list of values the statement sends back, so it cannot also be a bare table or column name there. */
%token TRETURNING
/* OVER is reserved, as it is in the SQL standard. It cannot be a soft keyword: inside a window
   specification an expression can be followed by a frame clause that starts with a plain word
   (ROWS, RANGE), so after `f(x)` one token of lookahead cannot tell a frame from a nested
   `f(x) OVER (...)`. Every other word a window uses — PARTITION, ROWS, RANGE, GROUPS, PRECEDING,
   FOLLOWING, UNBOUNDED, CURRENT, ROW, EXCLUDE — is a plain identifier checked in the parse action
   (WindowAst), so each stays usable as a table or column name. */
%token TOVER
/* The clock words of the SQL standard, reserved as in PostgreSQL: CURRENT_DATE alone is a call of
   current_date(), and a column with one of these names needs backticks or a qualifier (see clock_word). */
%token TCURRENT_DATE TCURRENT_TIMESTAMP TLOCALTIMESTAMP TCURRENT_TIME TLOCALTIME
/* One unquoted "table@index" pair, produced by a single scanner rule so the '@' never reaches the
   parser as a placeholder. Accepted only in the SHOW ... FROM INDEX productions and split there. */
%token TQUALIFIED_INDEX
/* Raw text between dollar quotes ($$ ... $$ or $tag$ ... $tag$): the body of CREATE FUNCTION. */
%token TDOLLARQUOTED

%%

/* The parser takes one statement per call, so `;` can only close it. SqlScriptSplitter cuts a script
   into statements before this point, and a second statement after the `;` is a syntax error. */
list    : stat { $$.n = $1.n; }
        | stat semicolons { $$.n = $1.n; }
        ;

semicolons : TSEMICOLON
           | semicolons TSEMICOLON
           ;

stat    : select_stmt { $$.n = $1.n; }
        | select_stmt locking_clause { $$.n = RowLockingAst.Wrap($1.n, $2.n); }
        | explain_stmt { $$.n = $1.n; }
        | update_stmt { $$.n = $1.n; }
        | delete_stmt { $$.n = $1.n; }
        | insert_stmt { $$.n = $1.n; }
        | create_table_stmt { $$.n = $1.n; }
        | drop_table_stmt { $$.n = $1.n; }
        | truncate_table_stmt { $$.n = $1.n; }
        | create_database_stmt { $$.n = $1.n; }
        | drop_database_stmt { $$.n = $1.n; }
        | rename_database_stmt { $$.n = $1.n; }
        | alter_database_alias_stmt { $$.n = $1.n; }
        | alter_database_edition_stmt { $$.n = $1.n; }
        | alter_table_stmt { $$.n = $1.n; }
        | show_stmt { $$.n = $1.n; }
        | create_index_stmt { $$.n = $1.n; }
        | drop_index_stmt { $$.n = $1.n; }
        | begin_stmt { $$.n = $1.n; }
        | commit_stmt { $$.n = $1.n; }
        | rollback_stmt { $$.n = $1.n; }
        | set_transaction_stmt { $$.n = $1.n; }
        | set_cluster_setting_stmt { $$.n = $1.n; }
        | reset_cluster_setting_stmt { $$.n = $1.n; }
        | analyze_stmt { $$.n = $1.n; }
        | evict_cache_stmt { $$.n = $1.n; }
        | flush_stmt { $$.n = $1.n; }
        | one_word_stmt { $$.n = $1.n; }
        | cancel_stmt { $$.n = $1.n; }
        | kill_stmt { $$.n = $1.n; }
        | comment_stmt { $$.n = $1.n; }
        | create_user_stmt { $$.n = $1.n; }
        | alter_user_stmt { $$.n = $1.n; }
        | drop_user_stmt { $$.n = $1.n; }
        | grant_stmt { $$.n = $1.n; }
        | revoke_stmt { $$.n = $1.n; }
        | create_view_stmt { $$.n = $1.n; }
        | drop_view_stmt { $$.n = $1.n; }
        | alter_view_stmt { $$.n = $1.n; }
        | create_matview_stmt { $$.n = $1.n; }
        | refresh_matview_stmt { $$.n = $1.n; }
        | drop_matview_stmt { $$.n = $1.n; }
        | alter_matview_stmt { $$.n = $1.n; }
        | create_sequence_stmt { $$.n = $1.n; }
        | drop_sequence_stmt { $$.n = $1.n; }
        | alter_sequence_stmt { $$.n = $1.n; }
        | create_trigger_stmt { $$.n = $1.n; }
        | drop_trigger_stmt { $$.n = $1.n; }
        | call_stmt { $$.n = $1.n; }
        | create_extension_stmt { $$.n = $1.n; }
        | alter_extension_stmt { $$.n = $1.n; }
        | drop_extension_stmt { $$.n = $1.n; }
        | create_function_stmt { $$.n = $1.n; }
        | create_procedure_stmt { $$.n = $1.n; }
        | alter_function_stmt { $$.n = $1.n; }
        /* WITH in front of a write, as in PostgreSQL. A CTE is never the target of the write: the
           target name always reads the table. A WITH in front of a SELECT is part of select_no_parens. */
        | with_clause update_stmt { $$.n = CommonTableExpressions.With($1.n, $2.n); }
        | with_clause delete_stmt { $$.n = CommonTableExpressions.With($1.n, $2.n); }
        | with_clause insert_stmt { $$.n = CommonTableExpressions.With($1.n, $2.n); }
        ;

/* SELECT … FOR UPDATE [OF t] [NOWAIT | SKIP LOCKED], and FOR NO KEY UPDATE as its synonym. Accepted
   only after a top-level select_stmt (the stat production above) and after the query of an EXPLAIN
   (explain_target), so a subquery, a view body, CTAS and INSERT … SELECT reject it as a syntax error.
   The strength words other than UPDATE and KEY
   and every option word are plain identifiers, checked by RowLockingAst, so no common word becomes
   reserved. FOR SHARE and FOR KEY SHARE parse here only to be refused with a clear error. */
locking_clause : TFOR lock_strength lock_options { $$.n = RowLockingAst.Clause($3.n); }
               ;

lock_strength : TUPDATE { $$.s = RowLockingAst.Strength(null, false, true); }
              | TIDENTIFIER TKEY TUPDATE { $$.s = RowLockingAst.Strength($1.s, true, true); }
              | TIDENTIFIER { $$.s = RowLockingAst.Strength($1.s, false, false); }
              | TKEY TIDENTIFIER { $$.s = RowLockingAst.Strength($2.s, true, false); }
              ;

lock_options : { $$.n = null; }
             | lock_options identifier { $$.n = RowLockingAst.AppendWord($1.n, $2.n); }
             | lock_options escaped_identifier { $$.n = RowLockingAst.AppendWord($1.n, $2.n); }
             ;

opt_distinct : TDISTINCT { $$.s = "1"; }
             | { $$.s = null; }
             ;

/* A query is a select core, a parenthesized query, or a set operation over two of them, followed by an
   optional ORDER BY / LIMIT / OFFSET. The layering is PostgreSQL's (select_no_parens, select_with_parens,
   select_clause, simple_select), and it is what keeps the grammar free of conflicts:
   - A select core holds no ORDER BY / LIMIT / OFFSET, so in `a UNION b ORDER BY 1` the ORDER BY can only
     belong to the whole set operation. An operand that needs its own must be in parentheses.
   - select_with_parens holds exactly one level of parentheses. A second level, `((SELECT 1))`, would be
     both a parenthesized query and a parenthesized scalar subquery in an expression, which LALR(1)
     cannot tell apart. In an expression it still parses, as the scalar subquery; as a statement or a
     derived table it does not.
   SetOperationAst builds the nodes: a set operation always ends up in the FROM slot of a Select of *,
   so every consumer of a Select keeps working (see NodeType.SetOperationReference). */
select_stmt : select_no_parens { $$.n = $1.n; }
            | select_with_parens { $$.n = $1.n; }
            ;

/* A WITH inside parentheses (a subquery, a derived table, an operand, a CTE body) is written out here,
   with every CTE inlined: such a query can read the columns of an enclosing query, so its rows are not
   computed once for the statement. Only a WITH at the start of a statement or of its source query
   reaches the end of the parse, where a CTE that is read two or more times is marked to be computed
   once (see CommonTableExpressions). */
select_with_parens : LPAREN select_no_parens RPAREN { $$.n = CommonTableExpressions.InlineNested($2.n); }
                   ;

select_no_parens : simple_select { $$.n = SetOperationAst.Finish($1.n, null, null, null); }
                 | select_clause order_clause opt_limit opt_offset { $$.n = SetOperationAst.Finish($1.n, $2.n, $3.n, $4.n); }
                 | select_clause limit_clause opt_offset { $$.n = SetOperationAst.Finish($1.n, null, $2.n, $3.n); }
                 | select_clause offset_clause { $$.n = SetOperationAst.Finish($1.n, null, null, $2.n); }
                 | with_clause select_clause { $$.n = CommonTableExpressions.With($1.n, SetOperationAst.Finish($2.n, null, null, null)); }
                 | with_clause select_clause order_clause opt_limit opt_offset { $$.n = CommonTableExpressions.With($1.n, SetOperationAst.Finish($2.n, $3.n, $4.n, $5.n)); }
                 | with_clause select_clause limit_clause opt_offset { $$.n = CommonTableExpressions.With($1.n, SetOperationAst.Finish($2.n, null, $3.n, $4.n)); }
                 | with_clause select_clause offset_clause { $$.n = CommonTableExpressions.With($1.n, SetOperationAst.Finish($2.n, null, null, $3.n)); }
                 ;

/* WITH [RECURSIVE] name [(c1, ...)] AS [[NOT] MATERIALIZED] (query) [, ...]. MATERIALIZED is already
   reserved for the materialized-view statements. RECURSIVE is a plain identifier, checked here by name,
   so it stays usable as a CTE name, a table name and a column name. */
with_clause : TWITH cte_list { sawWith = true; $$.n = $2.n; }
            | TWITH TIDENTIFIER cte_list
            {
                if (!string.Equals($2.s, "recursive", System.StringComparison.OrdinalIgnoreCase))
                    throw new CamusDBException(CamusDBErrorCodes.SqlSyntaxError, "syntax error, unexpected '" + $2.s + "' after WITH");
                sawWith = true;
                $$.n = CommonTableExpressions.Recursive($3.n);
            }
            ;

cte_list : cte_list TCOMMA common_table_expr { $$.n = new(NodeType.CommonTableExpressionList, $1.n, $3.n, null, null, null, null, null, null); }
         | common_table_expr { $$.n = $1.n; }
         ;

common_table_expr : any_identifier opt_cte_columns TAS opt_cte_materialized select_with_parens
                  { $$.n = CommonTableExpressions.Definition($1.n, $2.n, $4.s, $5.n); }
                  ;

opt_cte_columns : LPAREN table_function_column_list RPAREN { $$.n = $2.n; }
                | { $$.n = null; }
                ;

opt_cte_materialized : TMATERIALIZED { $$.s = CommonTableExpressions.Materialized; }
                     | TNOT TMATERIALIZED { $$.s = CommonTableExpressions.NotMaterialized; }
                     | { $$.s = null; }
                     ;

select_clause : simple_select { $$.n = $1.n; }
              | select_with_parens { $$.n = $1.n; }
              ;

simple_select : select_core { $$.n = $1.n; }
              | select_clause TUNION set_quantifier select_clause { $$.n = SetOperationAst.Combine(SetOperationAst.Union, $3.s, $1.n, $4.n); }
              | select_clause TEXCEPT set_quantifier select_clause { $$.n = SetOperationAst.Combine(SetOperationAst.Except, $3.s, $1.n, $4.n); }
              | select_clause TINTERSECT set_quantifier select_clause { $$.n = SetOperationAst.Combine(SetOperationAst.Intersect, $3.s, $1.n, $4.n); }
              ;

/* ALL keeps duplicate rows. DISTINCT, the default, is accepted for symmetry with PostgreSQL. ALL is a
   plain identifier: after the operator an operand can only start with SELECT or a parenthesis, so an
   identifier here can only be the quantifier, and the action checks the word. */
set_quantifier : TIDENTIFIER
                 {
                   if (!string.Equals($1.s, "all", System.StringComparison.OrdinalIgnoreCase))
                       throw new CamusDB.Core.CamusDBException(
                           CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                           "Expected ALL or DISTINCT after UNION, INTERSECT or EXCEPT, got '" + $1.s + "'");
                   $$.s = "ALL";
                 }
               | TDISTINCT { $$.s = null; }
               | { $$.s = null; }
               ;

select_core : TSELECT opt_distinct select_field_list TFROM select_table opt_as_of opt_where opt_group opt_having
            { $$.n = new(NodeType.Select, $3.n, $5.n, $7.n, null, null, null, $8.n, $2.s, $9.n, $6.n); }
            | TSELECT opt_distinct select_field_list
            { $$.n = new(NodeType.Select, $3.n, null, null, null, null, null, null, $2.s, null); }
            | TSELECT opt_distinct select_field_list TWHERE condition
            { $$.n = new(NodeType.Select, $3.n, null, $5.n, null, null, null, null, $2.s, null); }
            ;

order_clause : TORDER TBY order_list { $$.n = $3.n; }
             ;

limit_clause : TLIMIT select_limit_offset { $$.n = $2.n; }
             ;

offset_clause : TOFFSET select_limit_offset { $$.n = $2.n; }
              ;

/* AS OF SYSTEM TIME '<expr>' — time-travel read. Placed immediately after the FROM clause and before
   WHERE, matching the standard SQL time-travel placement. The scanner recognises the whole
   "AS OF SYSTEM TIME" phrase as a single TASOFSYSTEMTIME token, so it never collides with the
   table-alias rule (opt_table_alias : TAS any_identifier). The value is a string ('-10s' relative
   offset, or an absolute timestamp), a bare integer (Unix epoch milliseconds), a @placeholder, or the
   call follower_read_timestamp(); the executor resolves it to an HLC snapshot timestamp and pins the
   read to it. AsOfSystemTimeCall refuses a call of any other function. */
opt_as_of : TASOFSYSTEMTIME as_of_value { $$.n = $2.n; }
          | { $$.n = null; }
          ;

as_of_value : string { $$.n = $1.n; $$.s = $1.s; }
            | int { $$.n = $1.n; $$.s = $1.s; }
            | placeholder { $$.n = $1.n; $$.s = $1.s; }
            | identifier LPAREN RPAREN { $$.n = AsOfSystemTimeCall.Build($1.n.yytext, null); }
            | identifier LPAREN fcall_argument_list RPAREN { $$.n = AsOfSystemTimeCall.Build($1.n.yytext, $3.n); }
            ;

/* EXPLAIN [( LOGICAL | PHYSICAL | ANALYZE )] select_stmt [locking_clause]
   LOGICAL and PHYSICAL are plain identifiers dispatched at runtime.
   ANALYZE is a reserved keyword (TANALYZE) since ANALYZE TABLE was added, so it
   gets its own grammar alternative instead of going through the TIDENTIFIER branch.
   A locking read under EXPLAIN (ANALYZE) gets its own root type, because ANALYZE takes the row locks
   and a transport that knows only the root type must begin a writable transaction for it. */
explain_stmt : TEXPLAIN explain_target
             { $$.n = new(NodeType.Explain, $2.n, null, null, null, null, null, null, null); }
             | TEXPLAIN LPAREN TANALYZE RPAREN explain_target
             { $$.n = new(RowLockingAst.ExplainAnalyzeTypeOf($5.n), $5.n, null, null, null, null, null, null, null); }
             | TEXPLAIN LPAREN TIDENTIFIER RPAREN explain_target
             {
               string opt = $3.s.ToUpperInvariant();
               if (opt == "LOGICAL")
                   $$.n = new(NodeType.ExplainLogical, $5.n, null, null, null, null, null, null, null);
               else if (opt == "PHYSICAL")
                   $$.n = new(NodeType.ExplainPhysical, $5.n, null, null, null, null, null, null, null);
               else
                   throw new CamusDB.Core.CamusDBException(
                       CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                       "Unknown EXPLAIN option '" + $3.s + "'. Valid options are: LOGICAL, PHYSICAL, ANALYZE.");
             }
             ;

/* The query of an EXPLAIN: a select_stmt, or a locking read wrapped as at the statement root. */
explain_target : select_stmt { $$.n = $1.n; }
               | select_stmt locking_clause { $$.n = RowLockingAst.Wrap($1.n, $2.n); }
               ;

opt_having : THAVING condition { $$.n = new(NodeType.Having, $2.n, null, null, null, null, null, null, null); }
           | { $$.n = null; }
           ;

query_expr : select_with_parens { $$.n = $1.n; }
           ;

opt_where : TWHERE condition { $$.n = $2.n; }
          | { $$.n = null; }
          ;

opt_group : TGROUP TBY group_list { $$.n = new(NodeType.GroupBy, $3.n, null, null, null, null, null, null, null); }
          | { $$.n = null; }
          ;

opt_limit : TLIMIT select_limit_offset { $$.n = $2.n; }
          | { $$.n = null; }
          ;

opt_offset : TOFFSET select_limit_offset { $$.n = $2.n; }
           | { $$.n = null; }
           ;

group_list : group_list TCOMMA expr { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
           | expr { $$.n = $1.n; }
           ;

/* The optional RETURNING list hangs off extendedTwo in all four forms, so the executor finds it in
   one place whatever the row source is. The optional ON CONFLICT clause hangs off extendedThree as an
   OnConflict node. */
insert_stmt : TINSERT TINTO any_identifier LPAREN insert_field_list RPAREN TVALUES insert_batch_list opt_on_conflict opt_returning { $$.n = new(NodeType.Insert, $3.n, $5.n, $8.n, $10.n, $9.n, null, null, null); }
            | TINSERT TINTO any_identifier TVALUES insert_batch_list opt_on_conflict opt_returning { $$.n = new(NodeType.Insert, $3.n, null, $5.n, $7.n, $6.n, null, null, null); }
            /* INSERT ... SELECT: the source query hangs off extendedOne, the same slot the VALUES
               batch list uses, so both INSERT forms stay structurally parallel. */
            | TINSERT TINTO any_identifier LPAREN insert_field_list RPAREN select_stmt opt_on_conflict opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, $5.n, $7.n, $9.n, $8.n, null, null, null); }
            | TINSERT TINTO any_identifier select_stmt opt_on_conflict opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, null, $4.n, $6.n, $5.n, null, null, null); }
            /* The same four forms with PostgreSQL's OVERRIDING { SYSTEM | USER } VALUE between the
               column list and the row source. The clause is spelled out in separate productions
               rather than as an optional nonterminal: an empty alternative before the row source would
               have to be reduced on the "(" that may open either a column list or a parenthesized
               SELECT, which LALR(1) cannot decide. The kind travels in yytext ("system" or "user"). */
            | TINSERT TINTO any_identifier LPAREN insert_field_list RPAREN overriding_clause TVALUES insert_batch_list opt_on_conflict opt_returning { $$.n = new(NodeType.Insert, $3.n, $5.n, $9.n, $11.n, $10.n, null, null, $7.s); }
            | TINSERT TINTO any_identifier overriding_clause TVALUES insert_batch_list opt_on_conflict opt_returning { $$.n = new(NodeType.Insert, $3.n, null, $6.n, $8.n, $7.n, null, null, $4.s); }
            | TINSERT TINTO any_identifier LPAREN insert_field_list RPAREN overriding_clause select_stmt opt_on_conflict opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, $5.n, $8.n, $10.n, $9.n, null, null, $7.s); }
            | TINSERT TINTO any_identifier overriding_clause select_stmt opt_on_conflict opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, null, $5.n, $7.n, $6.n, null, null, $4.s); }
            /* UPSERT INTO t ..., the CockroachDB form. It is an INSERT whose OnConflict node says
               "upsert": the executor resolves the primary key as the arbiter and assigns every listed
               column that is not part of it. UPSERT is a plain identifier, checked here, so it stays
               usable as a table or column name. */
            | TIDENTIFIER TINTO any_identifier LPAREN insert_field_list RPAREN TVALUES insert_batch_list opt_returning { $$.n = new(NodeType.Insert, $3.n, $5.n, $8.n, $9.n, UpsertClause($1.s), null, null, null); }
            | TIDENTIFIER TINTO any_identifier TVALUES insert_batch_list opt_returning { $$.n = new(NodeType.Insert, $3.n, null, $5.n, $6.n, UpsertClause($1.s), null, null, null); }
            | TIDENTIFIER TINTO any_identifier LPAREN insert_field_list RPAREN select_stmt opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, $5.n, $7.n, $8.n, UpsertClause($1.s), null, null, null); }
            | TIDENTIFIER TINTO any_identifier select_stmt opt_returning { $$.n = new(NodeType.InsertSelect, $3.n, null, $4.n, $5.n, UpsertClause($1.s), null, null, null); }
			;

/* ON CONFLICT [ (cols) | ON CONSTRAINT name ] DO NOTHING
   ON CONFLICT ( (cols) | ON CONSTRAINT name ) DO UPDATE SET c = expr [, ...] [WHERE cond]
   CONFLICT, DO and NOTHING are plain identifiers, checked in the actions, so none of them becomes a
   reserved word. ON and CONSTRAINT are already keywords. See NodeType.OnConflict for the node shape. */
opt_on_conflict : TON TIDENTIFIER opt_conflict_target conflict_action { $$.n = OnConflictClause($2.s, $3.n, $4.n); }
                | /* empty */ { $$.n = null; }
                ;

/* The target node is an IdentifierList (or one Identifier) for the column form, and an
   OnConflictConstraint node holding the name for the ON CONSTRAINT form. */
opt_conflict_target : LPAREN insert_field_list RPAREN { $$.n = $2.n; }
                    | TON TCONSTRAINT any_identifier { $$.n = new(NodeType.OnConflictConstraint, $3.n, null, null, null, null, null, null, $3.n.yytext); }
                    | /* empty */ { $$.n = null; }
                    ;

conflict_action : TIDENTIFIER TIDENTIFIER { $$.n = ConflictDoNothing($1.s, $2.s); }
                | TIDENTIFIER TUPDATE TSET update_list opt_where { $$.n = ConflictDoUpdate($1.s, $4.n, $5.n); }
                ;

/* OVERRIDING SYSTEM VALUE / OVERRIDING USER VALUE. OVERRIDING, SYSTEM and VALUE are plain
   identifiers, not keywords, so no table or column name is reserved by the clause; USER is already a
   keyword. The words are checked here and the result is "system" or "user". */
overriding_clause : TIDENTIFIER TIDENTIFIER TIDENTIFIER
                    {
                      if (!string.Equals($1.s, "overriding", System.StringComparison.OrdinalIgnoreCase) ||
                          !string.Equals($2.s, "system", System.StringComparison.OrdinalIgnoreCase) ||
                          !string.Equals($3.s, "value", System.StringComparison.OrdinalIgnoreCase))
                          throw new CamusDB.Core.CamusDBException(
                              CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                              "Expected: OVERRIDING { SYSTEM | USER } VALUE, got '" + $1.s + " " + $2.s + " " + $3.s + "'");
                      $$.s = "system";
                    }
                  | TIDENTIFIER TUSER TIDENTIFIER
                    {
                      if (!string.Equals($1.s, "overriding", System.StringComparison.OrdinalIgnoreCase) ||
                          !string.Equals($3.s, "value", System.StringComparison.OrdinalIgnoreCase))
                          throw new CamusDB.Core.CamusDBException(
                              CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                              "Expected: OVERRIDING { SYSTEM | USER } VALUE, got '" + $1.s + " USER " + $3.s + "'");
                      $$.s = "user";
                    }
                  ;

/* The list is a select list: the same items, aliases and * a SELECT accepts. */
opt_returning : TRETURNING select_field_list { $$.n = $2.n; }
              | /* empty */ { $$.n = null; }
              ;

insert_batch_list : insert_batch_list TCOMMA insert_values { $$.n = new(NodeType.InsertBatchList, $1.n, $3.n, null, null, null, null, null, null); }
                  | insert_values { $$.n = $1.n; $$.s = $1.s; }
                  ;

insert_values : LPAREN values_list RPAREN { $$.n = $2.n; $$.s = $2.s; }
             ;

/* The optional RETURNING list hangs off extendedThree, because extendedTwo already holds LIMIT.
   StatementScope.GetReturningList knows the slot of each statement; read the list through it.
   The FROM list of UPDATE ... FROM hangs off extendedFour and the alias of the target off
   extendedFive; DmlJoinSlots reads both. The slots after RETURNING keep every older consumer of the
   node unchanged, and a placeholder in the FROM list is published after the placeholders of the
   SET list, the WHERE and RETURNING (see PlaceholderCollector). */
update_stmt : TUPDATE any_identifier opt_dml_alias TSET update_list opt_dml_from TWHERE condition opt_limit opt_returning
            { $$.n = new(NodeType.Update, $2.n, $5.n, $8.n, $9.n, $10.n, $6.n, $3.n, null); }
            /* UPDATE and DELETE without WHERE are refused on purpose, so one statement cannot change
               every row by accident. The rules exist only to name that rule in the error; without
               them the parser would report a bare "expecting TWHERE" syntax error. */
            | TUPDATE any_identifier opt_dml_alias TSET update_list opt_dml_from opt_limit opt_returning
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "UPDATE requires a WHERE clause, so that one statement cannot change every row by accident. " +
                    "To update every row, write WHERE TRUE");
            }
		    ;

/* The optional RETURNING list hangs off extendedTwo, the first free slot after LIMIT. The USING list
   hangs off extendedThree and the alias of the target off extendedFour; DmlJoinSlots reads both. */
delete_stmt : TDELETE TFROM any_identifier opt_dml_alias opt_dml_using TWHERE condition opt_limit opt_returning
            { $$.n = new(NodeType.Delete, $3.n, $7.n, $8.n, $9.n, $5.n, $4.n, null, null); }
            | TDELETE TFROM any_identifier opt_dml_alias opt_dml_using opt_limit opt_returning
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "DELETE requires a WHERE clause, so that one statement cannot delete every row by accident. " +
                    "To delete every row, write WHERE TRUE");
            }
			;

/* The alias of the target of UPDATE or DELETE (UPDATE accounts a, DELETE FROM orders AS o). */
opt_dml_alias : TAS any_identifier { $$.n = $2.n; }
              | identifier { $$.n = $1.n; }
              | escaped_identifier { $$.n = $1.n; }
              | { $$.n = null; }
              ;

/* The relations that UPDATE ... FROM joins to its target: every FROM form a SELECT takes. */
opt_dml_from : TFROM select_table { $$.n = $2.n; }
             | { $$.n = null; }
             ;

/* The relations that DELETE ... USING joins to its target: every FROM form a SELECT takes. */
opt_dml_using : TUSING select_table { $$.n = $2.n; }
              | { $$.n = null; }
              ;

begin_stmt : TBEGIN { $$.n = NodeAst.Begin; }
           | TSTART TTRANSACTION { $$.n = NodeAst.Begin; }
           /* BEGIN EDITION 'name' [WITH (DEADLINE = '…')]. EDITION is a plain identifier, checked here,
              so that it stays usable as a table or column name. */
           | TBEGIN TIDENTIFIER string
             {
                 RequireWord($2.s, "edition", "Expected: BEGIN EDITION '<name>' [WITH (DEADLINE = '<duration>')]");
                 $$.n = new(NodeType.BeginEdition, $3.n, null, null, null, null, null, null, null);
             }
           | TBEGIN TIDENTIFIER string TWITH LPAREN table_setting_list RPAREN
             {
                 RequireWord($2.s, "edition", "Expected: BEGIN EDITION '<name>' [WITH (DEADLINE = '<duration>')]");
                 $$.n = new(NodeType.BeginEdition, $3.n, $6.n, null, null, null, null, null, null);
             }
           ;

commit_stmt : TCOMMIT { $$.n = NodeAst.Commit; }             
            ;

rollback_stmt : TROLLBACK { $$.n = NodeAst.Rollback; }
              ;

/* SET TRANSACTION ISOLATION LEVEL SERIALIZABLE [READ ONLY | READ WRITE]
 *
 * Layout of the resulting NodeAst:
 *   yytext   = isolation level string ("Serializable" or "ReadCommitted")
 *   leftAst  = NodeType.String whose yytext is the mode ("ReadOnly" or "ReadWrite"), or null
 *              when the statement names no mode. A null mode keeps the transaction's current
 *              mode, so a read-only transaction stays read-only.
 *
 * The 5-identifier form covers:
 *     SET TRANSACTION ISOLATION LEVEL SERIALIZABLE
 * The 7-identifier form covers:
 *     SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY
 *     SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ WRITE
 *
 * gppg resolves the shift/reduce conflict between the two productions by preferring shift,
 * so the 5-identifier rule fires only when the 6th token is NOT an identifier (i.e. end of
 * statement), and the 7-identifier rule fires when it is.
 */
set_transaction_stmt
    : TSET TTRANSACTION TIDENTIFIER TIDENTIFIER TIDENTIFIER
      {
          if (!string.Equals($3.s, "isolation", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($4.s, "level", StringComparison.OrdinalIgnoreCase))
              throw new CamusDBException(
                  CamusDBErrorCodes.InvalidInput,
                  "Expected: SET TRANSACTION ISOLATION LEVEL {SERIALIZABLE | READ COMMITTED}");
          string level = $5.s.ToUpperInvariant() switch {
              "SERIALIZABLE"   => "Serializable",
              _ => throw new CamusDBException(
                      CamusDBErrorCodes.InvalidInput,
                      "Unknown isolation level '" + $5.s + "'. Expected: SERIALIZABLE or READ COMMITTED")
          };
          $$.n = new(NodeType.SetTransaction,
                     null,
                     null, null, null, null, null, null, level);
      }
    | TSET TTRANSACTION TIDENTIFIER TIDENTIFIER TIDENTIFIER TIDENTIFIER
      {
          // SET TRANSACTION ISOLATION LEVEL READ COMMITTED — the two-word level opts down from
          // the Serializable default. There is no READ ONLY|WRITE variant, so the mode is left null
          // and the transaction keeps the mode it has.
          if (!string.Equals($3.s, "isolation", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($4.s, "level", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($5.s, "read", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($6.s, "committed", StringComparison.OrdinalIgnoreCase))
              throw new CamusDBException(
                  CamusDBErrorCodes.InvalidInput,
                  "Expected: SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
          $$.n = new(NodeType.SetTransaction,
                     null,
                     null, null, null, null, null, null, "ReadCommitted");
      }
    | TSET TTRANSACTION TIDENTIFIER TIDENTIFIER
      {
          // SET TRANSACTION LOCKING  { PESSIMISTIC | OPTIMISTIC }
          // SET TRANSACTION PRIORITY { BACKGROUND | LOW | NORMAL | HIGH | CRITICAL }
          //
          // Both settings share ONE 4-token production and dispatch on $3. A second production with
          // the same token shape would be a reduce/reduce conflict, so a new 4-token SET TRANSACTION
          // setting must be added here rather than alongside.
          //
          // This 4-token form must be listed last so the parser prefers to shift when a 5th
          // TIDENTIFIER follows (gppg resolves shift/reduce by preferring shift, so the 5-token
          // isolation productions fire when there are more identifiers ahead).
          if (string.Equals($3.s, "locking", StringComparison.OrdinalIgnoreCase))
          {
              string lockingMode = $4.s.ToUpperInvariant() switch {
                  "PESSIMISTIC" => "Pessimistic",
                  "OPTIMISTIC"  => "Optimistic",
                  _ => throw new CamusDBException(
                          CamusDBErrorCodes.InvalidInput,
                          "Unknown locking mode '" + $4.s + "'. Expected: PESSIMISTIC or OPTIMISTIC")
              };
              $$.n = new(NodeType.SetTransactionLocking,
                         null, null, null, null, null, null, null, lockingMode);
          }
          else if (string.Equals($3.s, "priority", StringComparison.OrdinalIgnoreCase))
          {
              string priority = $4.s.ToUpperInvariant() switch {
                  "BACKGROUND" => "Background",
                  "LOW"        => "Low",
                  "NORMAL"     => "Normal",
                  "HIGH"       => "High",
                  "CRITICAL"   => "Critical",
                  _ => throw new CamusDBException(
                          CamusDBErrorCodes.InvalidInput,
                          "Unknown transaction priority '" + $4.s +
                          "'. Expected: BACKGROUND, LOW, NORMAL, HIGH or CRITICAL")
              };
              $$.n = new(NodeType.SetTransactionPriority,
                         null, null, null, null, null, null, null, priority);
          }
          else
              throw new CamusDBException(
                  CamusDBErrorCodes.InvalidInput,
                  "Expected: SET TRANSACTION LOCKING { PESSIMISTIC | OPTIMISTIC } or " +
                  "SET TRANSACTION PRIORITY { BACKGROUND | LOW | NORMAL | HIGH | CRITICAL }");
      }
    | TSET TTRANSACTION TIDENTIFIER TIDENTIFIER TIDENTIFIER TIDENTIFIER TIDENTIFIER
      {
          if (!string.Equals($3.s, "isolation", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($4.s, "level", StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($5.s, "serializable", StringComparison.OrdinalIgnoreCase))
              throw new CamusDBException(
                  CamusDBErrorCodes.InvalidInput,
                  "Expected: SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ {ONLY|WRITE}");
          if (!string.Equals($6.s, "read", StringComparison.OrdinalIgnoreCase))
              throw new CamusDBException(
                  CamusDBErrorCodes.InvalidInput,
                  "Expected READ ONLY or READ WRITE after isolation level");
          string mode = $7.s.ToUpperInvariant() switch {
              "ONLY"  => "ReadOnly",
              "WRITE" => "ReadWrite",
              _ => throw new CamusDBException(
                      CamusDBErrorCodes.InvalidInput,
                      "Expected ONLY or WRITE after READ, got '" + $7.s + "'")
          };
          NodeAst modeAst = mode == "ReadOnly"
              ? NodeAst.TransactionModeReadOnly
              : NodeAst.TransactionModeReadWrite;
          $$.n = new(NodeType.SetTransaction,
                     modeAst,
                     null, null, null, null, null, null, "Serializable");
      }
    ;

/* SET CLUSTER SETTING <name> = <value>
 * RESET CLUSTER SETTING <name>
 *
 * CLUSTER and SETTING are matched as plain identifiers, not keywords, so both stay usable as
 * column and table names; the words are validated in the action like SHOW ENGINE STATS. No
 * conflict with SET TRANSACTION (disambiguated by the reserved TTRANSACTION token) or with
 * ALTER TABLE ... RESET (TRESET there never starts a statement).
 *
 * Node layout: leftAst = setting-name identifier (dotted names like kahuna.x parse as one
 * qualified identifier, so they reach the executor and get the accurate restart-class rejection
 * instead of a syntax error); rightAst = the value literal (String/Integer/Float/Bool, or a bare
 * identifier so enum spellings like read_committed need no quotes).
 */
set_cluster_setting_stmt
    : TSET TIDENTIFIER TIDENTIFIER any_identifier TEQUALS cluster_setting_value
      {
          if (!string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($3.s, "setting", System.StringComparison.OrdinalIgnoreCase))
              throw new CamusDB.Core.CamusDBException(
                  CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                  "Expected: SET CLUSTER SETTING <name> = <value>");
          $$.n = new(NodeType.SetClusterSetting, $4.n, $6.n, null, null, null, null, null, null);
      }
    ;

reset_cluster_setting_stmt
    : TRESET TIDENTIFIER TIDENTIFIER any_identifier
      {
          if (!string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) ||
              !string.Equals($3.s, "setting", System.StringComparison.OrdinalIgnoreCase))
              throw new CamusDB.Core.CamusDBException(
                  CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                  "Expected: RESET CLUSTER SETTING <name>");
          $$.n = new(NodeType.ResetClusterSetting, $4.n, null, null, null, null, null, null, null);
      }
    ;

cluster_setting_value : string { $$.n = $1.n; }
                      | int { $$.n = $1.n; }
                      | float { $$.n = $1.n; }
                      | bool { $$.n = $1.n; }
                      | identifier { $$.n = $1.n; }
                      | TMINUS TDIGIT { $$.n = new(NodeType.Integer, null, null, null, null, null, null, null, string.Concat("-", $2.s)); }
                      | TMINUS TFLOAT { $$.n = new(NodeType.Float, null, null, null, null, null, null, null, string.Concat("-", $2.s)); }
                      ;

create_table_stmt : TCREATE TTABLE any_identifier TRELINK TTO string { $$.n = new(NodeType.CreateTableRelink, $3.n, $6.n, null, null, null, null, null, null); }
                  | TCREATE TTABLE any_identifier LPAREN create_table_item_list RPAREN opt_table_comment opt_table_settings { $$.n = new(NodeType.CreateTable, $3.n, $5.n, null, $7.n, $8.n, null, null, null); }
                  | TCREATE TTABLE TIF TNOT TEXISTS any_identifier LPAREN create_table_item_list RPAREN opt_table_comment opt_table_settings { $$.n = new(NodeType.CreateTableIfNotExists, $6.n, $8.n, null, $10.n, $11.n, null, null, null); }
                  | TCREATE TTABLE any_identifier LPAREN create_table_item_list RPAREN create_table_constraint_list opt_table_comment opt_table_settings { $$.n = new(NodeType.CreateTable, $3.n, $5.n, $7.n, $8.n, $9.n, null, null, null); }
                  | TCREATE TTABLE TIF TNOT TEXISTS any_identifier LPAREN create_table_item_list RPAREN create_table_constraint_list opt_table_comment opt_table_settings { $$.n = new(NodeType.CreateTableIfNotExists, $6.n, $8.n, $10.n, $11.n, $12.n, null, null, null); }
                  /* CREATE TABLE ... AS SELECT: no column list — names and types are derived from
                     the source query's output columns. */
                  | TCREATE TTABLE any_identifier TAS select_stmt opt_with_data { $$.n = new(NodeType.CreateTableAsSelect, $3.n, $5.n, null, null, null, null, null, $6.s); }
                  | TCREATE TTABLE TIF TNOT TEXISTS any_identifier TAS select_stmt opt_with_data { $$.n = new(NodeType.CreateTableAsSelectIfNotExists, $6.n, $8.n, null, null, null, null, null, $9.s); }
                  ;

/* WITH [NO] DATA. NO and DATA are matched as plain identifiers and validated here rather than
   promoted to reserved words, so an existing table or column named "data" keeps working. */
opt_with_data : TWITH TIDENTIFIER
                {
                  if (!string.Equals($2.s, "data", StringComparison.OrdinalIgnoreCase))
                      throw new CamusDBException(
                          CamusDBErrorCodes.InvalidInput,
                          "Expected WITH DATA or WITH NO DATA, got 'WITH " + $2.s + "'");
                  $$.s = "data";
                }
              | TWITH TIDENTIFIER TIDENTIFIER
                {
                  if (!string.Equals($2.s, "no", StringComparison.OrdinalIgnoreCase) ||
                      !string.Equals($3.s, "data", StringComparison.OrdinalIgnoreCase))
                      throw new CamusDBException(
                          CamusDBErrorCodes.InvalidInput,
                          "Expected WITH DATA or WITH NO DATA, got 'WITH " + $2.s + " " + $3.s + "'");
                  $$.s = "no data";
                }
              | { $$.s = null; }
              ;

/* TRUNCATE [TABLE] name — empties a base table by replacing its physical contents generation.
   The TABLE keyword is optional, matching PostgreSQL and MySQL. Exactly one target: several
   tables in one statement are out of scope, and widening any_identifier to a list later is not a
   breaking grammar change. */
truncate_table_stmt : TTRUNCATE TTABLE any_identifier opt_identity_action { $$.n = new(NodeType.TruncateTable, $3.n, null, null, null, null, null, null, $4.s); }
                    | TTRUNCATE any_identifier opt_identity_action { $$.n = new(NodeType.TruncateTable, $2.n, null, null, null, null, null, null, $3.s); }
                    ;

/* [ RESTART IDENTITY | CONTINUE IDENTITY ]. CONTINUE is the default and leaves every sequence
   alone; RESTART returns each sequence OWNED BY a column of this relation to its recorded start
   value. Both words are plain identifiers validated here, so "restart", "continue" and "identity"
   all stay usable as column names. */
opt_identity_action : TIDENTIFIER TIDENTIFIER
                      {
                        if (!string.Equals($2.s, "identity", System.StringComparison.OrdinalIgnoreCase))
                            throw new CamusDB.Core.CamusDBException(
                                CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                "Expected: TRUNCATE <table> [RESTART IDENTITY | CONTINUE IDENTITY], got '" + $1.s + " " + $2.s + "'");
                        if (string.Equals($1.s, "restart", System.StringComparison.OrdinalIgnoreCase))
                            $$.s = "restart identity";
                        else if (string.Equals($1.s, "continue", System.StringComparison.OrdinalIgnoreCase))
                            $$.s = "continue identity";
                        else
                            throw new CamusDB.Core.CamusDBException(
                                CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                "Expected RESTART IDENTITY or CONTINUE IDENTITY, got '" + $1.s + " " + $2.s + "'");
                      }
                    | { $$.s = null; }
                    ;

drop_table_stmt : TDROP TTABLE any_identifier { $$.n = new(NodeType.DropTable, $3.n, null, null, null, null, null, null, null); }
                | TDROP TTABLE any_identifier TFORCE { $$.n = new(NodeType.DropTable, $3.n, null, null, null, null, null, null, "force"); }
                | TDROP TTABLE TIF TEXISTS any_identifier { $$.n = new(NodeType.DropTableIfExists, $5.n, null, null, null, null, null, null, null); }
                | TDROP TTABLE TIF TEXISTS any_identifier TFORCE { $$.n = new(NodeType.DropTableIfExists, $5.n, null, null, null, null, null, null, "force"); }
                ;

/* ---------------------------------------------------------------------------------------------
   Views and materialized views.

   A non-materialized view carries: leftAst = name, rightAst = the body SELECT,
   extendedOne = the optional column-alias list, yytext = the WITH CHECK OPTION kind
   ("local"/"cascaded") or null.

   A materialized view carries: leftAst = name, rightAst = the body SELECT,
   extendedOne = the optional column-alias list, yytext = "data" or "nodata".
   --------------------------------------------------------------------------------------------- */

create_view_stmt : TCREATE TVIEW any_identifier opt_view_column_list TAS select_stmt opt_check_option
                   { $$.n = new(NodeType.CreateView, $3.n, $6.n, $4.n, null, null, null, null, $7.s); }
                 | TCREATE TOR TIDENTIFIER TVIEW any_identifier opt_view_column_list TAS select_stmt opt_check_option
                   {
                     if (!string.Equals($3.s, "replace", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: CREATE OR REPLACE VIEW, got 'CREATE OR " + $3.s + "'");
                     $$.n = new(NodeType.CreateOrReplaceView, $5.n, $8.n, $6.n, null, null, null, null, $9.s);
                   }
                 ;

opt_view_column_list : LPAREN view_column_list RPAREN { $$.n = $2.n; }
                     | { $$.n = null; }
                     ;

view_column_list : view_column_list TCOMMA any_identifier { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                 | any_identifier { $$.n = $1.n; $$.s = $1.s; }
                 ;

/* WITH [LOCAL | CASCADED] CHECK OPTION. CASCADED is the default when neither word is given,
   matching PostgreSQL. OPTION/LOCAL/CASCADED are plain identifiers validated here. */
opt_check_option : TWITH TCHECK TIDENTIFIER
                   {
                     if (!string.Equals($3.s, "option", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: WITH [LOCAL | CASCADED] CHECK OPTION, got 'WITH CHECK " + $3.s + "'");
                     $$.s = "cascaded";
                   }
                 | TWITH TIDENTIFIER TCHECK TIDENTIFIER
                   {
                     if (!string.Equals($4.s, "option", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: WITH [LOCAL | CASCADED] CHECK OPTION, got 'WITH " + $2.s + " CHECK " + $4.s + "'");
                     if (string.Equals($2.s, "local", System.StringComparison.OrdinalIgnoreCase))
                         $$.s = "local";
                     else if (string.Equals($2.s, "cascaded", System.StringComparison.OrdinalIgnoreCase))
                         $$.s = "cascaded";
                     else
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: WITH [LOCAL | CASCADED] CHECK OPTION, got 'WITH " + $2.s + " CHECK OPTION'");
                   }
                 | { $$.s = null; }
                 ;

/* CASCADE / RESTRICT. RESTRICT is the default: a drop that would orphan a dependent view is
   refused unless the user asks for the cascade explicitly. */
opt_drop_behavior : TIDENTIFIER
                    {
                      if (string.Equals($1.s, "cascade", System.StringComparison.OrdinalIgnoreCase))
                          $$.s = "cascade";
                      else if (string.Equals($1.s, "restrict", System.StringComparison.OrdinalIgnoreCase))
                          $$.s = "restrict";
                      else
                          throw new CamusDB.Core.CamusDBException(
                              CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                              "Expected CASCADE or RESTRICT, got '" + $1.s + "'");
                    }
                  | { $$.s = null; }
                  ;

drop_view_stmt : TDROP TVIEW view_name_list opt_drop_behavior { $$.n = new(NodeType.DropView, $3.n, null, null, null, null, null, null, $4.s); }
               | TDROP TVIEW TIF TEXISTS view_name_list opt_drop_behavior { $$.n = new(NodeType.DropViewIfExists, $5.n, null, null, null, null, null, null, $6.s); }
               ;

view_name_list : view_name_list TCOMMA any_identifier { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
               | any_identifier { $$.n = $1.n; $$.s = $1.s; }
               ;

alter_view_stmt : TALTER TVIEW any_identifier TRENAME TTO any_identifier { $$.n = new(NodeType.AlterViewRenameTo, $3.n, $6.n, null, null, null, null, null, null); }
                | TALTER TVIEW any_identifier TIDENTIFIER TTO any_identifier
                  {
                    if (!string.Equals($4.s, "owner", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Expected: ALTER VIEW <name> OWNER TO <user>, got '" + $4.s + " TO'");
                    $$.n = new(NodeType.AlterViewOwnerTo, $3.n, $6.n, null, null, null, null, null, null);
                  }
                ;

create_matview_stmt : TCREATE TMATERIALIZED TVIEW any_identifier opt_view_column_list TAS select_stmt opt_with_data
                      { $$.n = new(NodeType.CreateMaterializedView, $4.n, $7.n, $5.n, null, null, null, null, $8.s); }
                    | TCREATE TMATERIALIZED TVIEW TIF TNOT TEXISTS any_identifier opt_view_column_list TAS select_stmt opt_with_data
                      { $$.n = new(NodeType.CreateMaterializedViewIfNotExists, $7.n, $10.n, $8.n, null, null, null, null, $11.s); }
                    ;

/* REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]. CONCURRENTLY parses but is
   refused at execution rather than silently treated as a synonym for the plain form. */
refresh_matview_stmt : TREFRESH TMATERIALIZED TVIEW any_identifier opt_with_data
                       { $$.n = new(NodeType.RefreshMaterializedView, $4.n, null, null, null, null, null, null, $5.s); }
                     | TREFRESH TMATERIALIZED TVIEW TIDENTIFIER any_identifier opt_with_data
                       {
                         if (!string.Equals($4.s, "concurrently", System.StringComparison.OrdinalIgnoreCase))
                             throw new CamusDB.Core.CamusDBException(
                                 CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                 "Expected: REFRESH MATERIALIZED VIEW [CONCURRENTLY] <name>, got '" + $4.s + "'");
                         $$.n = new(NodeType.RefreshMaterializedView, $5.n, null, null, null, null, null, null, $6.s == null ? "concurrently" : "concurrently," + $6.s);
                       }
                     ;

drop_matview_stmt : TDROP TMATERIALIZED TVIEW view_name_list opt_drop_behavior { $$.n = new(NodeType.DropMaterializedView, $4.n, null, null, null, null, null, null, $5.s); }
                  | TDROP TMATERIALIZED TVIEW TIF TEXISTS view_name_list opt_drop_behavior { $$.n = new(NodeType.DropMaterializedViewIfExists, $6.n, null, null, null, null, null, null, $7.s); }
                  ;

alter_matview_stmt : TALTER TMATERIALIZED TVIEW any_identifier TRENAME TTO any_identifier { $$.n = new(NodeType.AlterMaterializedViewRenameTo, $4.n, $7.n, null, null, null, null, null, null); }
                   ;

/* ---------------------------------------------------------------------------------------------
   Sequences.

   The option list is gathered as a flat chain of words and numbers and validated in C# rather than
   given one production per option. That is deliberate: PostgreSQL accepts the options in any order
   and mixes one-word (CYCLE), two-word (NO CYCLE) and valued (CACHE 1) forms, and a grammar that
   tried to separate those shapes cannot tell a bare option followed by another option from a
   two-word option — an ambiguity LALR(1) resolves by guessing. Gathering the words keeps the
   grammar conflict-free and lets the error name the option that was wrong.

   leftAst = sequence name, rightAst = the option word chain (null when no options were given).
   --------------------------------------------------------------------------------------------- */

create_sequence_stmt : TCREATE TSEQUENCE any_identifier opt_sequence_option_list
                       { $$.n = new(NodeType.CreateSequence, $3.n, $4.n, null, null, null, null, null, null); }
                     | TCREATE TSEQUENCE TIF TNOT TEXISTS any_identifier opt_sequence_option_list
                       { $$.n = new(NodeType.CreateSequenceIfNotExists, $6.n, $7.n, null, null, null, null, null, null); }
                     ;

drop_sequence_stmt : TDROP TSEQUENCE any_identifier
                     { $$.n = new(NodeType.DropSequence, $3.n, null, null, null, null, null, null, null); }
                   | TDROP TSEQUENCE TIF TEXISTS any_identifier
                     { $$.n = new(NodeType.DropSequenceIfExists, $5.n, null, null, null, null, null, null, null); }
                   ;

alter_sequence_stmt : TALTER TSEQUENCE any_identifier TRENAME TTO any_identifier
                      { $$.n = new(NodeType.AlterSequenceRenameTo, $3.n, $6.n, null, null, null, null, null, null); }
                    | TALTER TSEQUENCE any_identifier sequence_option_list
                      { $$.n = new(NodeType.AlterSequence, $3.n, $4.n, null, null, null, null, null, null); }
                    ;

opt_sequence_option_list : sequence_option_list { $$.n = $1.n; }
                         | { $$.n = null; }
                         ;

sequence_option_list : sequence_option_list sequence_option_word
                       { $$.n = new(NodeType.SequenceOptionList, $1.n, $2.n, null, null, null, null, null, null); }
                     | sequence_option_word { $$.n = $1.n; $$.s = $1.s; }
                     ;

/* One word or one number of the option list. START, WITH and BY are already tokens for other
   statements, so they are folded back to their text here and the validator sees a uniform chain. */
sequence_option_word : TIDENTIFIER { $$.n = new(NodeType.SequenceOptionWord, null, null, null, null, null, null, null, $1.s); }
                     | TSTART { $$.n = new(NodeType.SequenceOptionWord, null, null, null, null, null, null, null, "start"); }
                     | TWITH { $$.n = new(NodeType.SequenceOptionWord, null, null, null, null, null, null, null, "with"); }
                     | TBY { $$.n = new(NodeType.SequenceOptionWord, null, null, null, null, null, null, null, "by"); }
                     | int { $$.n = $1.n; $$.s = $1.s; }
                     | TMINUS int { $$.n = new(NodeType.Integer, null, null, null, null, null, null, null, "-" + $2.n.yytext); }
                     ;

create_database_stmt : TCREATE TDATABASE any_identifier TRELINK TTO string { $$.n = new(NodeType.CreateDatabaseRelink, $3.n, $6.n, null, null, null, null, null, null); }
                     | TCREATE TDATABASE any_identifier { $$.n = new(NodeType.CreateDatabase, $3.n, null, null, null, null, null, null, null); }
                     | TCREATE TDATABASE TIF TNOT TEXISTS any_identifier { $$.n = new(NodeType.CreateDatabaseIfNotExists, $6.n, null, null, null, null, null, null, null); }
                     | TCREATE TDATABASE any_identifier TBRANCH TFROM any_identifier { $$.n = new(NodeType.CreateDatabaseBranch, $3.n, $6.n, null, null, null, null, null, null); }
                     | TCREATE TDATABASE TIF TNOT TEXISTS any_identifier TBRANCH TFROM any_identifier { $$.n = new(NodeType.CreateDatabaseBranchIfNotExists, $6.n, $9.n, null, null, null, null, null, null); }
                     ;

drop_database_stmt : TDROP TDATABASE any_identifier { $$.n = new(NodeType.DropDatabase, $3.n, null, null, null, null, null, null, null); }
                   | TDROP TDATABASE any_identifier TFORCE { $$.n = new(NodeType.DropDatabase, $3.n, null, null, null, null, null, null, "force"); }
                   | TDROP TDATABASE TIF TEXISTS any_identifier { $$.n = new(NodeType.DropDatabaseIfExists, $5.n, null, null, null, null, null, null, null); }
                   | TDROP TDATABASE TIF TEXISTS any_identifier TFORCE { $$.n = new(NodeType.DropDatabaseIfExists, $5.n, null, null, null, null, null, null, "force"); }
				;

/* Both spellings produce the same node. ALTER TABLE already has a RENAME TO form, so requiring
   RENAME DATABASE for the database case was an inconsistency users hit. */
rename_database_stmt : TRENAME TDATABASE any_identifier TTO any_identifier { $$.n = new(NodeType.RenameDatabase, $3.n, $5.n, null, null, null, null, null, null); }
                     | TALTER TDATABASE any_identifier TRENAME TTO any_identifier { $$.n = new(NodeType.RenameDatabase, $3.n, $6.n, null, null, null, null, null, null); }
                     /* WITH (ALIAS = true [, DEADLINE = '<duration>']) keeps the old name as an alias of the database. */
                     | TRENAME TDATABASE any_identifier TTO any_identifier TWITH LPAREN table_setting_list RPAREN { $$.n = new(NodeType.RenameDatabase, $3.n, $5.n, $8.n, null, null, null, null, null); }
                     | TALTER TDATABASE any_identifier TRENAME TTO any_identifier TWITH LPAREN table_setting_list RPAREN { $$.n = new(NodeType.RenameDatabase, $3.n, $6.n, $9.n, null, null, null, null, null); }
                     ;

/* ALTER DATABASE <name> DROP ALIAS <alias>. ALIAS is a plain identifier, checked in the action, so that it
   does not become a reserved word. */
alter_database_alias_stmt : TALTER TDATABASE any_identifier TDROP TIDENTIFIER any_identifier
                            {
                                RequireWord($5.s, "alias", "Expected: ALTER DATABASE <name> DROP ALIAS <alias>");
                                $$.n = new(NodeType.DropDatabaseAlias, $3.n, $6.n, null, null, null, null, null, null);
                            }
                          ;

/* The lifecycle of a schema edition. COMPLETE, EDITION and DEADLINE are plain identifiers, checked in
   the actions, so that none of them becomes a reserved word. */
alter_database_edition_stmt
    : TALTER TDATABASE any_identifier TIDENTIFIER TIDENTIFIER string
      {
          RequireWord($4.s, "complete", "Expected: ALTER DATABASE <name> COMPLETE EDITION '<edition>' [FORCE]");
          RequireWord($5.s, "edition", "Expected: ALTER DATABASE <name> COMPLETE EDITION '<edition>' [FORCE]");
          $$.n = new(NodeType.CompleteEdition, $3.n, $6.n, null, null, null, null, null, null);
      }
    /* FORCE completes the edition while the previous edition still has recent use. */
    | TALTER TDATABASE any_identifier TIDENTIFIER TIDENTIFIER string TFORCE
      {
          RequireWord($4.s, "complete", "Expected: ALTER DATABASE <name> COMPLETE EDITION '<edition>' [FORCE]");
          RequireWord($5.s, "edition", "Expected: ALTER DATABASE <name> COMPLETE EDITION '<edition>' [FORCE]");
          $$.n = new(NodeType.CompleteEdition, $3.n, $6.n, null, null, null, null, null, "force");
      }
    | TALTER TDATABASE any_identifier TROLLBACK TIDENTIFIER string
      {
          RequireWord($5.s, "edition", "Expected: ALTER DATABASE <name> ROLLBACK EDITION '<edition>'");
          $$.n = new(NodeType.RollbackEdition, $3.n, $6.n, null, null, null, null, null, null);
      }
    | TALTER TDATABASE any_identifier TALTER TIDENTIFIER string TSET LPAREN table_setting_list RPAREN
      {
          RequireWord($5.s, "edition", "Expected: ALTER DATABASE <name> ALTER EDITION '<edition>' SET (DEADLINE = '<duration>')");
          $$.n = new(NodeType.AlterEditionSet, $3.n, $6.n, $9.n, null, null, null, null, null);
      }
    ;

comment_stmt : TCOMMENT TON TTABLE any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnTable, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TCOLUMN any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnColumn, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TINDEX any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnIndex, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TDATABASE any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnDatabase, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TSEQUENCE any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnSequence, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TVIEW any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnView, $4.n, $6.n, null, null, null, null, null, null); }
             | TCOMMENT TON TMATERIALIZED TVIEW any_identifier TIS comment_value { $$.n = new(NodeType.CommentOnMaterializedView, $5.n, $7.n, null, null, null, null, null, null); }
             ;

/* A null node distinguishes "IS NULL" (remove the comment) from "IS ''" (store an empty string). */
comment_value : string { $$.n = $1.n; $$.s = $1.s; }
              | TNULL { $$.n = null; }
              ;

/* User / privilege DDL. All server-level (no context database). The password value reuses the
   existing `string`/`placeholder` nonterminals so a network client can bind it as a parameter and
   keep the cleartext out of the SQL text. rightAst = secret (null = no password), extendedOne =
   plugin identifier (null = defaulted). */
create_user_stmt : TCREATE TUSER any_identifier { $$.n = new(NodeType.CreateUser, $3.n, null, null, null, null, null, null, null); }
                 | TCREATE TUSER any_identifier TIDENTIFIED TWITH any_identifier TBY auth_secret { $$.n = new(NodeType.CreateUser, $3.n, $8.n, $6.n, null, null, null, null, null); }
                 | TCREATE TUSER any_identifier TIDENTIFIED TBY auth_secret { $$.n = new(NodeType.CreateUser, $3.n, $6.n, null, null, null, null, null, null); }
                 | TCREATE TUSER TIF TNOT TEXISTS any_identifier { $$.n = new(NodeType.CreateUserIfNotExists, $6.n, null, null, null, null, null, null, null); }
                 | TCREATE TUSER TIF TNOT TEXISTS any_identifier TIDENTIFIED TWITH any_identifier TBY auth_secret { $$.n = new(NodeType.CreateUserIfNotExists, $6.n, $11.n, $9.n, null, null, null, null, null); }
                 | TCREATE TUSER TIF TNOT TEXISTS any_identifier TIDENTIFIED TBY auth_secret { $$.n = new(NodeType.CreateUserIfNotExists, $6.n, $9.n, null, null, null, null, null, null); }
                 ;

alter_user_stmt : TALTER TUSER any_identifier TIDENTIFIED TWITH any_identifier TBY auth_secret { $$.n = new(NodeType.AlterUser, $3.n, $8.n, $6.n, null, null, null, null, null); }
                | TALTER TUSER any_identifier TIDENTIFIED TBY auth_secret { $$.n = new(NodeType.AlterUser, $3.n, $6.n, null, null, null, null, null, null); }
                | TALTER TUSER any_identifier TIDENTIFIED TWITH any_identifier TBY auth_secret TIDENTIFIER auth_secret
                  {
                    if (!string.Equals($9.s, "replace", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Expected: ALTER USER ... IDENTIFIED BY ... REPLACE ..., got '" + $9.s + "'");
                    $$.n = new(NodeType.AlterUser, $3.n, $8.n, $6.n, $10.n, null, null, null, null);
                  }
                | TALTER TUSER any_identifier TIDENTIFIED TBY auth_secret TIDENTIFIER auth_secret
                  {
                    if (!string.Equals($7.s, "replace", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Expected: ALTER USER ... IDENTIFIED BY ... REPLACE ..., got '" + $7.s + "'");
                    $$.n = new(NodeType.AlterUser, $3.n, $6.n, null, $8.n, null, null, null, null);
                  }
                ;

drop_user_stmt : TDROP TUSER any_identifier { $$.n = new(NodeType.DropUser, $3.n, null, null, null, null, null, null, null); }
               | TDROP TUSER TIF TEXISTS any_identifier { $$.n = new(NodeType.DropUserIfExists, $5.n, null, null, null, null, null, null, null); }
               ;

/* Scope kind carried in yytext; extendedOne holds the object identifier node (db name, dotted
   db.table for the table form, or the name of a routine with or without its database), null for the
   global *.* form. */
grant_stmt : TGRANT privilege_list TON TMULT TDOT TMULT TTO any_identifier { $$.n = new(NodeType.Grant, $2.n, $8.n, null, null, null, null, null, "global"); }
           | TGRANT privilege_list TON any_identifier TDOT TMULT TTO any_identifier { $$.n = new(NodeType.Grant, $2.n, $8.n, $4.n, null, null, null, null, "database"); }
           | TGRANT privilege_list TON any_identifier TTO any_identifier { $$.n = new(NodeType.Grant, $2.n, $6.n, $4.n, null, null, null, null, "table"); }
           /* EXTENSION, FUNCTION or PROCEDURE, which are not keywords: the action checks the word. */
           | TGRANT privilege_list TON TIDENTIFIER any_identifier TTO any_identifier { $$.n = new(NodeType.Grant, $2.n, $7.n, $5.n, null, null, null, null, GrantRoutineWord($4.s)); }
           ;

revoke_stmt : TREVOKE privilege_list TON TMULT TDOT TMULT TFROM any_identifier { $$.n = new(NodeType.Revoke, $2.n, $8.n, null, null, null, null, null, "global"); }
            | TREVOKE privilege_list TON any_identifier TDOT TMULT TFROM any_identifier { $$.n = new(NodeType.Revoke, $2.n, $8.n, $4.n, null, null, null, null, "database"); }
            | TREVOKE privilege_list TON any_identifier TFROM any_identifier { $$.n = new(NodeType.Revoke, $2.n, $6.n, $4.n, null, null, null, null, "table"); }
            | TREVOKE privilege_list TON TIDENTIFIER any_identifier TFROM any_identifier { $$.n = new(NodeType.Revoke, $2.n, $7.n, $5.n, null, null, null, null, GrantRoutineWord($4.s)); }
            ;

privilege_list : privilege_list TCOMMA privilege { $$.n = new(NodeType.GrantPrivilegeList, $1.n, $3.n, null, null, null, null, null, null); }
               | privilege { $$.n = $1.n; }
               ;

privilege : TSELECT { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "select"); }
          | TINSERT { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "insert"); }
          | TUPDATE { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "update"); }
          | TDELETE { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "delete"); }
          | TCREATE TTABLE { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "create table"); }
          | TDROP { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "drop"); }
          | TALTER { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "alter"); }
          | TINDEX { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "index"); }
          | TCREATE { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, "create"); }
          /* ALL / ALL PRIVILEGES: 'all' is deliberately NOT a reserved keyword (it is a legal column
             name and appears in EVICT CACHE ALL), so it arrives as an identifier and the creator
             validates its text. */
          | TIDENTIFIER TPRIVILEGES { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, $1.s); }
          | TIDENTIFIER { $$.n = new(NodeType.GrantPrivilege, null, null, null, null, null, null, null, $1.s); }
          ;

auth_secret : string { $$.n = $1.n; }
            | placeholder { $$.n = $1.n; }
            ;

alter_table_stmt : TALTER TTABLE any_identifier TWADD any_identifier field_type { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $5.n, $6.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD any_identifier field_type create_table_field_constraint_list { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $5.n, $6.n, $7.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCOLUMN any_identifier field_type { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $6.n, $7.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCOLUMN any_identifier field_type create_table_field_constraint_list { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $6.n, $7.n, $8.n, null, null, null, null); }
                 /* ADD COLUMN with a type written as an identifier: JSONB / JSON and BIGINT (SERIAL needs a
                    new identity, which ADD COLUMN does not create). */
                 | TALTER TTABLE any_identifier TWADD any_identifier TIDENTIFIER { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $5.n, TypeFromWord($6.s), null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD any_identifier TIDENTIFIER create_table_field_constraint_list { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $5.n, TypeFromWord($6.s), $7.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCOLUMN any_identifier TIDENTIFIER { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $6.n, TypeFromWord($7.s), null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCOLUMN any_identifier TIDENTIFIER create_table_field_constraint_list { $$.n = new(NodeType.AlterTableAddColumn, $3.n, $6.n, TypeFromWord($7.s), $8.n, null, null, null, null); }
				 | TALTER TTABLE any_identifier TDROP any_identifier { $$.n = new(NodeType.AlterTableDropColumn, $3.n, $5.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP TCOLUMN any_identifier { $$.n = new(NodeType.AlterTableDropColumn, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP any_identifier TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($6.s, "down", "Expected: ALTER TABLE <table> DROP COLUMN <column> DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableDropColumn, $3.n, $5.n, $9.n, null, null, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TDROP TCOLUMN any_identifier TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($7.s, "down", "Expected: ALTER TABLE <table> DROP COLUMN <column> DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableDropColumn, $3.n, $6.n, $10.n, null, null, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TIDENTIFIER field_type TUSING LPAREN condition RPAREN TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($7.s, "type", "Expected: ALTER TABLE <table> ALTER COLUMN <column> TYPE <type> USING (<expression>) DOWN USING (<expression>)");
                     RequireWord($13.s, "down", "Expected: ALTER TABLE <table> ALTER COLUMN <column> TYPE <type> USING (<expression>) DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableAlterColumnType, $3.n, $6.n, $8.n, $11.n, $16.n, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TIDENTIFIER TIDENTIFIER TUSING LPAREN condition RPAREN TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($7.s, "type", "Expected: ALTER TABLE <table> ALTER COLUMN <column> TYPE <type> USING (<expression>) DOWN USING (<expression>)");
                     RequireWord($13.s, "down", "Expected: ALTER TABLE <table> ALTER COLUMN <column> TYPE <type> USING (<expression>) DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableAlterColumnType, $3.n, $6.n, TypeFromWord($8.s), $11.n, $16.n, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TWADD TINDEX any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddIndex, $3.n, $6.n, $8.n, $10.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TINDEX any_identifier TON LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddIndex, $3.n, $6.n, $9.n, $11.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TUNIQUE any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndex, $3.n, $6.n, $8.n, $10.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TUNIQUE any_identifier TON LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndex, $3.n, $6.n, $9.n, $11.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TUNIQUE TINDEX any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndex, $3.n, $7.n, $9.n, $11.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TUNIQUE TINDEX any_identifier TON LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndex, $3.n, $7.n, $10.n, $12.n, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP TINDEX any_identifier { $$.n = new(NodeType.AlterTableDropIndex, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP TINDEX TIF TEXISTS any_identifier { $$.n = new(NodeType.AlterTableDropIndexIfExists, $3.n, $8.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TPRIMARY TKEY LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.AlterTableAddPrimaryKey, $3.n, $8.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP TPRIMARY TKEY { $$.n = new(NodeType.AlterTableDropPrimaryKey, $3.n, null, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TRENAME TTO any_identifier { $$.n = new(NodeType.AlterTableRenameTo, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TRENAME TCOLUMN any_identifier TTO any_identifier { $$.n = new(NodeType.AlterTableRenameColumn, $3.n, $6.n, $8.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TRENAME TINDEX any_identifier TTO any_identifier { $$.n = new(NodeType.AlterTableRenameIndex, $3.n, $6.n, $8.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCONSTRAINT any_identifier TCHECK LPAREN condition RPAREN { $$.n = new(NodeType.AlterTableAddConstraintCheck, $3.n, $9.n, null, null, null, null, null, $6.n.yytext); }
                 | TALTER TTABLE any_identifier TWADD fk_table_constraint { $$.n = new(NodeType.AlterTableAddConstraintForeignKey, $3.n, $5.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TWADD TCONSTRAINT any_identifier fk_table_constraint { $7.n.yytext = $6.n.yytext; $$.n = new(NodeType.AlterTableAddConstraintForeignKey, $3.n, $7.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TDROP TCONSTRAINT any_identifier { $$.n = new(NodeType.AlterTableDropConstraint, $3.n, null, null, null, null, null, null, $6.n.yytext); }
                 | TALTER TTABLE any_identifier TALTER any_identifier TSET TNOT TNULL { $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $5.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TSET TNOT TNULL { $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TALTER any_identifier TSET TNOT TNULL TUSING LPAREN condition RPAREN { $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $5.n, $11.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TSET TNOT TNULL TUSING LPAREN condition RPAREN { $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $6.n, $12.n, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TALTER any_identifier TSET TNOT TNULL TUSING LPAREN condition RPAREN TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($13.s, "down", "Expected: ALTER TABLE <table> ALTER COLUMN <column> SET NOT NULL USING (<expression>) DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $5.n, $11.n, $16.n, null, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TSET TNOT TNULL TUSING LPAREN condition RPAREN TIDENTIFIER TUSING LPAREN condition RPAREN {
                     RequireWord($14.s, "down", "Expected: ALTER TABLE <table> ALTER COLUMN <column> SET NOT NULL USING (<expression>) DOWN USING (<expression>)");
                     $$.n = new(NodeType.AlterTableSetNotNull, $3.n, $6.n, $12.n, $17.n, null, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TALTER any_identifier TDROP TNOT TNULL { $$.n = new(NodeType.AlterTableDropNotNull, $3.n, $5.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TALTER any_identifier TSET TIDENTIFIER TIDENTIFIER
                   {
                     if (!string.Equals($7.s, "storage", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: ALTER TABLE <table> ALTER [COLUMN] <column> SET STORAGE <strategy>, got 'SET " + $7.s + "'");
                     $$.n = new(NodeType.AlterTableSetColumnStorage, $3.n, $5.n, null, null, null, null, null, $8.s);
                   }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TSET TIDENTIFIER TIDENTIFIER
                   {
                     if (!string.Equals($8.s, "storage", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: ALTER TABLE <table> ALTER [COLUMN] <column> SET STORAGE <strategy>, got 'SET " + $8.s + "'");
                     $$.n = new(NodeType.AlterTableSetColumnStorage, $3.n, $6.n, null, null, null, null, null, $9.s);
                   }
                 | TALTER TTABLE any_identifier TIDENTIFIER TIDENTIFIER
                   {
                     if (!string.Equals($4.s, "rewrite", System.StringComparison.OrdinalIgnoreCase) ||
                         !string.Equals($5.s, "storage", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: ALTER TABLE <table> REWRITE STORAGE [INLINE], got '" + $4.s + " " + $5.s + "'");
                     $$.n = new(NodeType.AlterTableRewriteStorage, $3.n, null, null, null, null, null, null, null);
                   }
                 | TALTER TTABLE any_identifier TIDENTIFIER TIDENTIFIER TIDENTIFIER
                   {
                     if (!string.Equals($4.s, "rewrite", System.StringComparison.OrdinalIgnoreCase) ||
                         !string.Equals($5.s, "storage", System.StringComparison.OrdinalIgnoreCase) ||
                         !string.Equals($6.s, "inline", System.StringComparison.OrdinalIgnoreCase))
                         throw new CamusDB.Core.CamusDBException(
                             CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                             "Expected: ALTER TABLE <table> REWRITE STORAGE [INLINE], got '" + $4.s + " " + $5.s + " " + $6.s + "'");
                     $$.n = new(NodeType.AlterTableRewriteStorage, $3.n, null, null, null, null, null, null, "inline");
                   }
                 | TALTER TTABLE any_identifier TALTER TCOLUMN any_identifier TDROP TNOT TNULL { $$.n = new(NodeType.AlterTableDropNotNull, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TSET LPAREN table_setting_list RPAREN { $$.n = new(NodeType.AlterTableSetSetting, $3.n, $6.n, null, null, null, null, null, null); }
                 | TALTER TTABLE any_identifier TRESET LPAREN table_setting_key_list RPAREN { $$.n = new(NodeType.AlterTableResetSetting, $3.n, $6.n, null, null, null, null, null, null); }
				 ;

table_setting_list : table_setting_list TCOMMA table_setting { $$.n = new(NodeType.UpdateList, $1.n, $3.n, null, null, null, null, null, null); }
                   | table_setting { $$.n = $1.n; }
                   ;

table_setting : any_identifier TEQUALS bool { $$.n = new(NodeType.UpdateItem, $1.n, $3.n, null, null, null, null, null, null); }
              | any_identifier TEQUALS string { $$.n = new(NodeType.UpdateItem, $1.n, $3.n, null, null, null, null, null, null); }
              | any_identifier TEQUALS int { $$.n = new(NodeType.UpdateItem, $1.n, $3.n, null, null, null, null, null, null); }
              ;

table_setting_key_list : table_setting_key_list TCOMMA any_identifier { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                       | any_identifier { $$.n = $1.n; $$.s = $1.s; }
                       ;

create_index_stmt : TCREATE TINDEX any_identifier TON any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddIndex, $5.n, $3.n, $7.n, $9.n, null, null, null, null); }
                  | TCREATE TINDEX TIF TNOT TEXISTS any_identifier TON any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddIndexIfNotExists, $8.n, $6.n, $10.n, $12.n, null, null, null, null); }
                  | TCREATE TUNIQUE TINDEX any_identifier TON any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndex, $6.n, $4.n, $8.n, $10.n, null, null, null, null); }
                  | TCREATE TUNIQUE TINDEX TIF TNOT TEXISTS any_identifier TON any_identifier LPAREN index_element_list RPAREN index_include_clause { $$.n = new(NodeType.AlterTableAddUniqueIndexIfNotExists, $9.n, $7.n, $11.n, $13.n, null, null, null, null); }
                  /* CREATE INDEX ... USING <method> (col [opclass]) and the CockroachDB CREATE INVERTED INDEX.
                     GIN, BTREE, INVERTED and the operator class are plain identifiers, so none of them
                     becomes a reserved word; the actions check the words. USING is reserved for
                     DELETE ... USING (see the token list). A GIN index builds the AST of CREATE INDEX with
                     "gin" in its text, so every consumer of that node handles it. */
                  | TCREATE TINDEX any_identifier TON any_identifier TUSING TIDENTIFIER LPAREN method_index_list RPAREN { $$.n = new(NodeType.AlterTableAddIndex, $5.n, $3.n, $9.n, null, null, null, null, IndexMethod($7.s, $9.n)); }
                  | TCREATE TINDEX TIF TNOT TEXISTS any_identifier TON any_identifier TUSING TIDENTIFIER LPAREN method_index_list RPAREN { $$.n = new(NodeType.AlterTableAddIndexIfNotExists, $8.n, $6.n, $12.n, null, null, null, null, IndexMethod($10.s, $12.n)); }
                  | TCREATE TIDENTIFIER TINDEX any_identifier TON any_identifier LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.AlterTableAddIndex, $6.n, $4.n, $8.n, null, null, null, null, InvertedIndexWord($2.s)); }
                  | TCREATE TIDENTIFIER TINDEX TIF TNOT TEXISTS any_identifier TON any_identifier LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.AlterTableAddIndexIfNotExists, $9.n, $7.n, $11.n, null, null, null, null, InvertedIndexWord($2.s)); }
                  ;

/* The column list of CREATE INDEX ... USING: an index column, optionally followed by an operator class
   name (jsonb_ops, jsonb_path_ops). The class is checked by IndexMethod and not kept: both jsonb
   classes build the same GIN index. */
method_index_list : method_index_list TCOMMA method_index_item { $$.n = new(NodeType.IndexIdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                  | method_index_item { $$.n = $1.n; $$.s = $1.s; }
                  ;

method_index_item : identifier_index { $$.n = $1.n; $$.s = $1.s; }
                  | any_identifier TIDENTIFIER { $$.n = OperatorClassColumn($1.n, $2.s); }
                  ;

/* DROP INDEX [IF EXISTS] <index> ON <table>, and DROP INDEX [IF EXISTS] <table>.<index>. Both build
   the AST of ALTER TABLE <table> DROP INDEX [IF EXISTS] <index>, so all three forms share one path.
   Index names are unique per table, not per database, so the bare DROP INDEX <index> has nothing to
   resolve against: the qualified rule reaches DropIndexQualified, which refuses it. */
drop_index_stmt : TDROP TINDEX any_identifier TON any_identifier { $$.n = new(NodeType.AlterTableDropIndex, $5.n, $3.n, null, null, null, null, null, null); }
                | TDROP TINDEX TIF TEXISTS any_identifier TON any_identifier { $$.n = new(NodeType.AlterTableDropIndexIfExists, $7.n, $5.n, null, null, null, null, null, null); }
                | TDROP TINDEX any_identifier { $$.n = DropIndexQualified(NodeType.AlterTableDropIndex, $3.n.yytext); }
                | TDROP TINDEX TIF TEXISTS any_identifier { $$.n = DropIndexQualified(NodeType.AlterTableDropIndexIfExists, $5.n.yytext); }
                ;

index_include_clause : { $$.n = null; }
                     | TINCLUDE LPAREN identifier_index_list RPAREN { $$.n = $3.n; }
                     ;

/* Optional trailing COMMENT '...' on an inline KEY / UNIQUE KEY definition, so the DDL that
   SHOW CREATE TABLE emits parses back to the same index comment. Null when absent. */
opt_inline_comment : { $$.n = null; }
                   | TCOMMENT string { $$.n = $2.n; }
                   ;

/* Optional trailing COMMENT '...' after the closing paren of CREATE TABLE. Null when absent. */
opt_table_comment : { $$.n = null; }
                  | TCOMMENT string { $$.n = $2.n; }
                  ;

opt_table_settings : { $$.n = null; }
                   | TWITH LPAREN table_setting_list RPAREN { $$.n = $3.n; }
                   ;

show_stmt : TSHOW TCOLUMNS TFROM any_identifier { $$.n = new(NodeType.ShowColumns, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TTABLES { $$.n = NodeAst.ShowTables; }
          | TSHOW TTABLES TLIKE string { $$.n = new(NodeType.ShowTables, $4.n, null, null, null, null, null, null, null); }
          /* The FROM and IN forms name their own database, so they get their own node type: the
             transports route a statement by its root type only, and this one must run with no
             context database and no transaction. leftAst = pattern (as for SHOW TABLES),
             rightAst = database. */
          | TSHOW TTABLES TFROM any_identifier { $$.n = new(NodeType.ShowTablesFrom, null, $4.n, null, null, null, null, null, null); }
          | TSHOW TTABLES TIN any_identifier { $$.n = new(NodeType.ShowTablesFrom, null, $4.n, null, null, null, null, null, null); }
          | TSHOW TTABLES TFROM any_identifier TLIKE string { $$.n = new(NodeType.ShowTablesFrom, $6.n, $4.n, null, null, null, null, null, null); }
          | TSHOW TTABLES TIN any_identifier TLIKE string { $$.n = new(NodeType.ShowTablesFrom, $6.n, $4.n, null, null, null, null, null, null); }
          | TDESCRIBE any_identifier { $$.n = new(NodeType.ShowColumns, $2.n, null, null, null, null, null, null, null); }
          | TDESC any_identifier { $$.n = new(NodeType.ShowColumns, $2.n, null, null, null, null, null, null, null); }
          | TSHOW TCREATE TTABLE any_identifier { $$.n = new(NodeType.ShowCreateTable, $4.n, null, null, null, null, null, null, null); }
          /* WITHOUT INDEXES renders the table without its secondary indexes, so a caller that
             creates them separately — a dump replayed with deferred index builds — does not get
             them built inline before the rows load. The PRIMARY KEY is always rendered: it is
             part of the table definition and cannot be created by CREATE INDEX. */
          | TSHOW TCREATE TTABLE any_identifier TWITHOUT TINDEXES { $$.n = new(NodeType.ShowCreateTable, $4.n, NodeAst.WithoutIndexes, null, null, null, null, null, null); }
          | TSHOW TVIEWS { $$.n = new(NodeType.ShowViews, null, null, null, null, null, null, null, null); }
          | TSHOW TVIEWS TLIKE string { $$.n = new(NodeType.ShowViews, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TMATERIALIZED TVIEWS { $$.n = new(NodeType.ShowMaterializedViews, null, null, null, null, null, null, null, null); }
          | TSHOW TMATERIALIZED TVIEWS TLIKE string { $$.n = new(NodeType.ShowMaterializedViews, $5.n, null, null, null, null, null, null, null); }
          | TSHOW TCREATE TVIEW any_identifier { $$.n = new(NodeType.ShowCreateView, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TCREATE TMATERIALIZED TVIEW any_identifier { $$.n = new(NodeType.ShowCreateMaterializedView, $5.n, null, null, null, null, null, null, null); }
          | TSHOW TSEQUENCES { $$.n = new(NodeType.ShowSequences, null, null, null, null, null, null, null, null); }
          | TSHOW TSEQUENCES TLIKE string { $$.n = new(NodeType.ShowSequences, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TCREATE TSEQUENCE any_identifier { $$.n = new(NodeType.ShowCreateSequence, $4.n, null, null, null, null, null, null, null); }
          /* SHOW CREATE FUNCTION <name>. FUNCTION is a plain identifier that ShowCreateFunctionStatement
             checks; the other SHOW CREATE forms each name a keyword token, so the shapes cannot collide. */
          | TSHOW TCREATE TIDENTIFIER any_identifier { $$.n = ShowCreateFunctionStatement($3.s, $4.n); }
          /* SHOW CREATE TRIGGER <name> ON <table>. TRIGGER is a plain identifier, checked in the action;
             the ON makes the shape longer than SHOW CREATE FUNCTION, so the two do not collide. */
          | TSHOW TCREATE TIDENTIFIER any_identifier TON any_identifier { $$.n = ShowCreateTriggerStatement($3.s, $4.n, $6.n); }
          | TSHOW TDATABASE { $$.n = NodeAst.ShowDatabase; }
          /* SHOW DATABASE ALIASES: ALIASES is a plain identifier, checked in the action. */
          | TSHOW TDATABASE TIDENTIFIER
          {
            RequireWord($3.s, "aliases", "Expected: SHOW DATABASE ALIASES");
            $$.n = new(NodeType.ShowDatabaseAliases, null, null, null, null, null, null, null, null);
          }
          | TSHOW TDATABASES { $$.n = NodeAst.ShowDatabases; }
          | TSHOW TDATABASES TLIKE string { $$.n = new(NodeType.ShowDatabases, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TINDEXES TFROM any_identifier { $$.n = new(NodeType.ShowIndexes, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TINDEX TFROM any_identifier { $$.n = new(NodeType.ShowIndexes, $4.n, null, null, null, null, null, null, null); }
          /* USAGE is a plain identifier validated in the action, so the word stays usable as a table
             and column name. The identifier after TINDEX keeps these distinct from SHOW INDEX FROM on
             one token of lookahead. */
          | TSHOW TINDEX TIDENTIFIER
          {
            RequireIndexUsageWord($3.s);
            $$.n = new(NodeType.ShowIndexUsage, null, null, null, null, null, null, null, null);
          }
          | TSHOW TINDEX TIDENTIFIER TFROM any_identifier
          {
            RequireIndexUsageWord($3.s);
            $$.n = new(NodeType.ShowIndexUsage, $5.n, null, null, null, null, null, null, null);
          }
          /* SHOW CLUSTER INDEX USAGE: CLUSTER and USAGE are plain identifiers that the action checks.
             INDEX in third position is a keyword token, so these shapes cannot collide with the
             two-identifier ENGINE STATS / CLUSTER SETTINGS shape below. */
          | TSHOW TIDENTIFIER TINDEX TIDENTIFIER
          {
            RequireClusterIndexUsageWords($2.s, $4.s);
            $$.n = new(NodeType.ShowClusterIndexUsage, null, null, null, null, null, null, null, null);
          }
          | TSHOW TIDENTIFIER TINDEX TIDENTIFIER TFROM any_identifier
          {
            RequireClusterIndexUsageWords($2.s, $4.s);
            $$.n = new(NodeType.ShowClusterIndexUsage, $6.n, null, null, null, null, null, null, null);
          }
          | TSHOW TBRANCHES TFROM any_identifier { $$.n = new(NodeType.ShowBranches, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TANCESTORS TFROM any_identifier { $$.n = new(NodeType.ShowAncestors, $4.n, null, null, null, null, null, null, null); }
          | TSHOW TORPHAN TTABLES { $$.n = new(NodeType.ShowOrphanTables, null, null, null, null, null, null, null, null); }
          | TSHOW TORPHAN TDATABASES { $$.n = new(NodeType.ShowOrphanDatabases, null, null, null, null, null, null, null, null); }
          | TSHOW TGRANTS { $$.n = new(NodeType.ShowGrants, null, null, null, null, null, null, null, null); }
          | TSHOW TGRANTS TFOR any_identifier { $$.n = new(NodeType.ShowGrants, $4.n, null, null, null, null, null, null, null); }
          /* SHOW GRANTS FOR * — every account's grants. The star is TMULT, which any_identifier can
             never derive, so this production cannot conflict with the one above it. The spelling was
             chosen over FOR ALL deliberately: "all" arrives as a plain TIDENTIFIER, so SHOW GRANTS FOR
             all already parses as a request for an account named "all", and giving that text a second
             meaning would silently change behaviour for anyone who has such an account. */
          | TSHOW TGRANTS TFOR TMULT { $$.n = new(NodeType.ShowAllGrants, null, null, null, null, null, null, null, null); }
          /* STATISTICS is likewise matched as a plain identifier, so the word stays usable as a
             column and table name. The TFOR in third position keeps this production distinct from
             the two-identifier ENGINE STATS / CLUSTER SETTINGS shape below, so neither conflicts. */
          | TSHOW TIDENTIFIER TFOR any_identifier
          {
            if (!string.Equals($2.s, "statistics", System.StringComparison.OrdinalIgnoreCase))
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW STATISTICS FOR [TABLE] <table>");
            $$.n = new(NodeType.ShowStatistics, $4.n, null, null, null, null, null, null, null);
          }
          | TSHOW TIDENTIFIER TFOR TTABLE any_identifier
          {
            if (!string.Equals($2.s, "statistics", System.StringComparison.OrdinalIgnoreCase))
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW STATISTICS FOR [TABLE] <table>");
            $$.n = new(NodeType.ShowStatistics, $5.n, null, null, null, null, null, null, null);
          }
          /* ENGINE STATS, CLUSTER SETTINGS, SLOW QUERIES, STATEMENT STATS, CLUSTER QUERIES, CLUSTER
             CONNECTIONS, CLUSTER TRANSACTIONS and CLUSTER MEMBERS are matched as plain identifiers, not
             keywords, so every one of those words remains usable as a column and table name. The
             statements share ONE two-identifier production dispatched on the words — a second production
             with the same token shape would be a reduce/reduce conflict, the same constraint SET
             TRANSACTION LOCKING/PRIORITY documents. */
          | TSHOW TIDENTIFIER TIDENTIFIER
          {
            if (string.Equals($2.s, "engine", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "stats", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowEngineStats, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "settings", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterSettings, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "slow", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowSlowQueries, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "statement", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "stats", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowStatementStats, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterQueries, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "connections", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterConnections, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "transactions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterTransactions, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "members", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterMembers, null, null, null, null, null, null, null, null);
            else
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW ENGINE STATS [LIKE '<pattern>'], SHOW CLUSTER SETTINGS [LIKE '<pattern>'], SHOW SLOW QUERIES [LIKE '<pattern>'], SHOW STATEMENT STATS [LIKE '<pattern>'], SHOW CLUSTER QUERIES [LIKE '<pattern>'], SHOW CLUSTER CONNECTIONS, SHOW CLUSTER TRANSACTIONS, SHOW CLUSTER MEMBERS or SHOW CLUSTER INDEX USAGE [FROM <table>]");
          }
          | TSHOW TIDENTIFIER TIDENTIFIER TLIKE string
          {
            if (string.Equals($2.s, "engine", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "stats", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowEngineStats, $5.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "settings", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterSettings, $5.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "slow", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowSlowQueries, $5.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "statement", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "stats", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowStatementStats, $5.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "cluster", System.StringComparison.OrdinalIgnoreCase) &&
                string.Equals($3.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowClusterQueries, $5.n, null, null, null, null, null, null, null);
            else
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW ENGINE STATS [LIKE '<pattern>'], SHOW CLUSTER SETTINGS [LIKE '<pattern>'], SHOW SLOW QUERIES [LIKE '<pattern>'], SHOW STATEMENT STATS [LIKE '<pattern>'], SHOW CLUSTER QUERIES [LIKE '<pattern>'], SHOW CLUSTER CONNECTIONS, SHOW CLUSTER TRANSACTIONS, SHOW CLUSTER MEMBERS or SHOW CLUSTER INDEX USAGE [FROM <table>]");
          }
          /* VARIABLES, USERS, QUERIES, CONNECTIONS, TRANSACTIONS and PARTITIONS are likewise plain identifiers rather than
             keywords, so all of these words stay usable as column and table names. "users" in particular is a table name in most
             schemas, so reserving it would be a real regression. The two statements share ONE
             production per token shape and are dispatched on the word, because a second production
             with the same token shape would be a reduce/reduce conflict — the same constraint the
             ENGINE STATS / CLUSTER SETTINGS / SLOW QUERIES rules above document.

             Note the singular TUSER token already exists for CREATE USER and is NOT reused here:
             GPLEX resolves by longest match, so "users" matches {Identifier} (5 characters) rather
             than {TUser} (4) and reaches the parser as TIDENTIFIER with no lexer rule of its own. */
          | TSHOW TIDENTIFIER
          {
            if (string.Equals($2.s, "variables", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowVariables, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "users", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowUsers, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowQueries, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "connections", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowConnections, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "transactions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowTransactions, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "extensions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowExtensions, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "functions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowFunctions, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "procedures", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowProcedures, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "triggers", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowTriggers, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "partitions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowPartitions, null, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "editions", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowEditions, null, null, null, null, null, null, null, null);
            else
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW VARIABLES [LIKE '<pattern>'], SHOW USERS [LIKE '<pattern>'], SHOW QUERIES [LIKE '<pattern>'], SHOW CONNECTIONS, SHOW TRANSACTIONS, SHOW EXTENSIONS, SHOW FUNCTIONS, SHOW PROCEDURES, SHOW TRIGGERS [ON <table>], SHOW PARTITIONS or SHOW EDITIONS");
          }
          /* SHOW TRIGGERS ON <table>: TRIGGERS is a plain identifier, checked in the action. */
          | TSHOW TIDENTIFIER TON any_identifier { $$.n = ShowTriggersOnStatement($2.s, $4.n); }
          /* SHOW EDITION '<edition>': EDITION is a plain identifier, checked in the action. */
          | TSHOW TIDENTIFIER string
          {
            RequireWord($2.s, "edition", "Expected: SHOW EDITION '<edition>'");
            $$.n = new(NodeType.ShowEdition, $3.n, null, null, null, null, null, null, null);
          }
          | TSHOW TIDENTIFIER TLIKE string
          {
            if (string.Equals($2.s, "variables", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowVariables, $4.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "users", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowUsers, $4.n, null, null, null, null, null, null, null);
            else if (string.Equals($2.s, "queries", System.StringComparison.OrdinalIgnoreCase))
                $$.n = new(NodeType.ShowQueries, $4.n, null, null, null, null, null, null, null);
            else
                throw new CamusDB.Core.CamusDBException(
                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                    "Expected: SHOW VARIABLES [LIKE '<pattern>'], SHOW USERS [LIKE '<pattern>'], SHOW QUERIES [LIKE '<pattern>'] or SHOW CONNECTIONS");
          }
          /* RANGES, RANGE and ROW are matched as plain identifiers and validated in the action, so
             all three stay usable as table and column names — "range" and "rows" in particular are
             common enough that reserving them would be a real regression. The plural/singular word
             and the presence of FOR ROW are paired here rather than accepted in any combination:
             the four productions below are the only accepted shapes.

             The FROM continuation keeps these distinct from SHOW VARIABLES (TSHOW TIDENTIFIER) and
             from ENGINE STATS / CLUSTER SETTINGS (TSHOW TIDENTIFIER TIDENTIFIER) on one token of
             lookahead. The two FROM TABLE productions differ only by the trailing FOR ROW clause,
             which is a shift-versus-reduce decision one lookahead token settles — unlike two
             productions of identical token shape, which would be a reduce/reduce conflict. */
          | TSHOW TIDENTIFIER TFROM TTABLE any_identifier
          {
            RequireShowRangesWord($2.s, plural: true);
            $$.n = new(NodeType.ShowRanges, $5.n, null, null, null, null, null, null, null);
          }
          | TSHOW TIDENTIFIER TFROM TINDEX TQUALIFIED_INDEX
          {
            RequireShowRangesWord($2.s, plural: true);
            $$.n = QualifiedIndexRanges($5.s, null);
          }
          | TSHOW TIDENTIFIER TFROM TTABLE any_identifier TFOR TIDENTIFIER LPAREN in_value_list RPAREN
          {
            RequireShowRangesWord($2.s, plural: false);
            RequireRowWord($7.s);
            $$.n = new(NodeType.ShowRanges, $5.n, null, $9.n, null, null, null, null, null);
          }
          | TSHOW TIDENTIFIER TFROM TINDEX TQUALIFIED_INDEX TFOR TIDENTIFIER LPAREN in_value_list RPAREN
          {
            RequireShowRangesWord($2.s, plural: false);
            RequireRowWord($7.s);
            $$.n = QualifiedIndexRanges($5.s, $9.n);
          }
          ;

analyze_stmt : TANALYZE any_identifier
             { $$.n = new(NodeType.AnalyzeTable, $2.n, null, null, null, null, null, null, null); }
             | TANALYZE TTABLE any_identifier
             { $$.n = new(NodeType.AnalyzeTable, $3.n, null, null, null, null, null, null, null); }
             ;

evict_cache_stmt : TEVICT TIDENTIFIER TSTRING
                 {
                   if (!string.Equals($2.s, "cache", System.StringComparison.OrdinalIgnoreCase))
                       throw new CamusDB.Core.CamusDBException(
                           CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                           "Expected: EVICT CACHE '<name>' or EVICT CACHE ALL");
                   $$.n = new(NodeType.EvictCache, null, null, null, null, null, null, null, $3.s);
                 }
                 | TEVICT TIDENTIFIER TIDENTIFIER
                 {
                   if (!string.Equals($2.s, "cache", System.StringComparison.OrdinalIgnoreCase) ||
                       !string.Equals($3.s, "all", System.StringComparison.OrdinalIgnoreCase))
                       throw new CamusDB.Core.CamusDBException(
                           CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                           "Expected: EVICT CACHE '<name>' or EVICT CACHE ALL");
                   $$.n = new(NodeType.EvictCacheAll, null, null, null, null, null, null, null, null);
                 }
                 ;

/* FLUSH PRIVILEGES / FLUSH SESSIONS. "flush" and "sessions" stay plain identifiers and are validated
   in the action, exactly as EVICT CACHE does above, so neither word is reserved. TPRIVILEGES is an
   existing token, which is why the two forms have different token shapes and cannot conflict.

   Any statement of two plain words reaches the second production. RequireFlushWord refuses a first
   word other than FLUSH: SAVEPOINT sp1 is an unsupported statement, and an incomplete CANCEL QUERY
   gets the form of CANCEL QUERY. */
flush_stmt : TIDENTIFIER TPRIVILEGES
           {
             RequireFlushWord($1.s);
             $$.n = new(NodeType.FlushPrivileges, null, null, null, null, null, null, null, null);
           }
           | TIDENTIFIER TIDENTIFIER
           {
             RequireFlushWord($1.s);
             if (!string.Equals($2.s, "sessions", System.StringComparison.OrdinalIgnoreCase))
                 throw new CamusDB.Core.CamusDBException(CamusDB.Core.CamusDBErrorCodes.InvalidInput, FlushGuidance);
             $$.n = new(NodeType.FlushSessions, null, null, null, null, null, null, null, null);
           }
           ;

/* A statement of one plain word, such as VACUUM. No CamusDB statement is one plain word, so this
   production only refuses it: by name, or with the form of FLUSH, CANCEL, KILL, CALL or UPSERT when
   the word is one of those. It reduces on the end of the statement, and every other production that
   starts with TIDENTIFIER shifts a second token, so the two cannot conflict. */
one_word_stmt : TIDENTIFIER { $$.n = RefuseOneWordStatement($1.s); }
              ;

/* CANCEL QUERY '<id>' or CANCEL QUERY @param. "cancel" and "query" stay plain identifiers and are
   validated in the action, as FLUSH does above, so neither word is reserved. It shares the
   TIDENTIFIER TIDENTIFIER prefix with FLUSH SESSIONS and CALL; the token after the two identifiers (a
   string or a placeholder here, end of input for FLUSH SESSIONS, an opening parenthesis for CALL) is
   what tells them apart, and one token of lookahead settles that as a shift, so they cannot conflict. */
cancel_stmt : TIDENTIFIER TIDENTIFIER activity_id
            {
              RequireStatementWord($1.s, "cancel");
              if (!string.Equals($2.s, "query", System.StringComparison.OrdinalIgnoreCase))
                  throw new CamusDB.Core.CamusDBException(CamusDB.Core.CamusDBErrorCodes.InvalidInput, CancelGuidance);
              $$.n = new(NodeType.CancelQuery, $3.n, null, null, null, null, null, null, null);
            }
            ;

/* KILL TRANSACTION '<id>' or KILL TRANSACTION @param. "kill" stays a plain identifier and is validated
   in the action; TRANSACTION is already a reserved token (START TRANSACTION, SET TRANSACTION). No other
   statement starts with an identifier followed by TRANSACTION, so the shape cannot conflict with FLUSH
   or CANCEL QUERY. */
kill_stmt : TIDENTIFIER TTRANSACTION activity_id
          {
            RequireStatementWord($1.s, "kill");
            $$.n = new(NodeType.KillTransaction, $3.n, null, null, null, null, null, null, null);
          }
          ;

/* The id of CANCEL QUERY and KILL TRANSACTION: a string literal, or a placeholder bound from the
   request's parameters. A caller that holds the id as a value binds it, and never builds SQL text
   around it. The statement resolves the placeholder and refuses a value that is not a string. */
activity_id : string { $$.n = $1.n; }
            | placeholder { $$.n = $1.n; }
            ;

/* CREATE TRIGGER <name> ON <table> {BEFORE|AFTER} <event>[, <event>...] EXTERNAL NAME '<Type>', the
   same with LANGUAGE csharp AS $$ body $$ for a body of inline C#, and
   DROP TRIGGER <name> ON <table>. No word is reserved: TRIGGER, BEFORE, AFTER, EXTERNAL and NAME are

   plain identifiers that CreateTriggerStatement / DropTriggerStatement check, so each stays usable as
   a table or column name. No other statement starts with CREATE or DROP followed by an identifier, so
   the shapes cannot collide. The events are the INSERT, UPDATE and DELETE tokens. */
create_trigger_stmt : TCREATE TIDENTIFIER any_identifier TON any_identifier TIDENTIFIER trigger_event_list TIDENTIFIER TIDENTIFIER string
                      { $$.n = CreateTriggerStatement($2.s, $3.n, $5.n, $6.s, $7.s, $8.s, $9.s, $10.n); }
                    | TCREATE TIDENTIFIER any_identifier TON any_identifier TIDENTIFIER trigger_event_list TIDENTIFIER TIDENTIFIER TAS TDOLLARQUOTED
                      { $$.n = CreateInlineTriggerStatement($2.s, $3.n, $5.n, $6.s, $7.s, $8.s, $9.s, $11.s); }
                    ;


drop_trigger_stmt : TDROP TIDENTIFIER any_identifier TON any_identifier
                    { $$.n = DropTriggerStatement($2.s, $3.n, $5.n); }
                  ;

trigger_event_list : trigger_event_list TCOMMA trigger_event { $$.s = $1.s + "," + $3.s; }
                   | trigger_event { $$.s = $1.s; }
                   ;

trigger_event : TINSERT { $$.s = "insert"; }
              | TUPDATE { $$.s = "update"; }
              | TDELETE { $$.s = "delete"; }
              ;

/* CREATE EXTENSION [IF NOT EXISTS] <name> [VERSION '<v>'], ALTER EXTENSION <name> UPDATE [TO '<v>']
   and DROP EXTENSION [IF EXISTS] <name>. No word is reserved: EXTENSION and VERSION are plain
   identifiers that CreateExtensionStatement / AlterExtensionStatement / DropExtensionStatement check,
   so each stays usable as a table or column name. CREATE and DROP share the TCREATE/TDROP TIDENTIFIER
   any_identifier prefix with the trigger statements; the token after the name (ON for a trigger) tells
   them apart. IF is a keyword token, never an identifier, so the IF forms do not overlap the others.
   UPDATE and TO are the existing keyword tokens. */
create_extension_stmt : TCREATE TIDENTIFIER any_identifier
                        { $$.n = CreateExtensionStatement($2.s, $3.n, null, null, false); }
                      | TCREATE TIDENTIFIER any_identifier TIDENTIFIER string
                        { $$.n = CreateExtensionStatement($2.s, $3.n, $4.s, $5.n, false); }
                      | TCREATE TIDENTIFIER TIF TNOT TEXISTS any_identifier
                        { $$.n = CreateExtensionStatement($2.s, $6.n, null, null, true); }
                      | TCREATE TIDENTIFIER TIF TNOT TEXISTS any_identifier TIDENTIFIER string
                        { $$.n = CreateExtensionStatement($2.s, $6.n, $7.s, $8.n, true); }
                      ;

alter_extension_stmt : TALTER TIDENTIFIER any_identifier TUPDATE
                       { $$.n = AlterExtensionStatement($2.s, $3.n, null); }
                     | TALTER TIDENTIFIER any_identifier TUPDATE TTO string
                       { $$.n = AlterExtensionStatement($2.s, $3.n, $6.n); }
                     ;

drop_extension_stmt : TDROP TIDENTIFIER any_identifier
                      { $$.n = DropExtensionStatement($2.s, $3.n, false); }
                    | TDROP TIDENTIFIER TIF TEXISTS any_identifier
                      { $$.n = DropExtensionStatement($2.s, $5.n, true); }
                    ;

/* CREATE [OR REPLACE] FUNCTION <name>([<param> <type>, ...]) RETURNS <type>
       [RETURNS NULL ON NULL INPUT | CALLED ON NULL INPUT] LANGUAGE csharp AS $$ <body> $$
   and ALTER FUNCTION <name> OWNER TO <user>. DROP FUNCTION [IF EXISTS] <name> shares the two
   productions of drop_extension_stmt, which dispatch on the word after DROP. The PROCEDURE forms of
   ALTER and DROP share the same productions.

   No word is reserved: FUNCTION, REPLACE, RETURNS, CALLED, INPUT, LANGUAGE, OWNER and the language
   name are plain identifiers that the helper methods check, so each stays usable as a table or
   column name. CREATE FUNCTION shares the TCREATE TIDENTIFIER any_identifier prefix with the
   extension and trigger statements; the opening parenthesis after the name tells it apart on one
   token of lookahead. The three forms of function_returns differ on the token after the type's
   following word: an identifier (the language name), NULL, or ON. */
create_function_stmt : TCREATE TIDENTIFIER any_identifier LPAREN function_params RPAREN function_returns TAS TDOLLARQUOTED
                       { $$.n = CreateFunctionStatement($2.s, null, $3.n, $5.n, $7.n, $9.s); }
                     | TCREATE TOR TIDENTIFIER TIDENTIFIER any_identifier LPAREN function_params RPAREN function_returns TAS TDOLLARQUOTED
                       { $$.n = CreateFunctionStatement($4.s, $3.s, $5.n, $7.n, $9.n, $11.s); }
                     ;

function_params : function_param_list { $$.n = $1.n; }
                | { $$.n = null; }
                ;

function_param_list : function_param_list TCOMMA function_param { $$.n = new(NodeType.FunctionParameterList, $1.n, $3.n, null, null, null, null, null, null); }
                    | function_param { $$.n = $1.n; }
                    ;

function_param : identifier field_type { $$.n = new(NodeType.FunctionParameter, $1.n, $2.n, null, null, null, null, null, null); }
               | escaped_identifier field_type { $$.n = new(NodeType.FunctionParameter, $1.n, $2.n, null, null, null, null, null, null); }
               ;

function_returns : TIDENTIFIER field_type TIDENTIFIER TIDENTIFIER
                   { $$.n = FunctionReturns($1.s, $2.n, null, null, $3.s, $4.s); }
                 | TIDENTIFIER field_type TIDENTIFIER TNULL TON TNULL TIDENTIFIER TIDENTIFIER TIDENTIFIER
                   { $$.n = FunctionReturns($1.s, $2.n, $3.s, $7.s, $8.s, $9.s); }
                 | TIDENTIFIER field_type TIDENTIFIER TON TNULL TIDENTIFIER TIDENTIFIER TIDENTIFIER
                   { $$.n = FunctionReturns($1.s, $2.n, $3.s, $6.s, $7.s, $8.s); }
                 ;

/* CREATE [OR REPLACE] PROCEDURE <name>([<param> <type>, ...]) LANGUAGE csharp AS $$ <body> $$. PROCEDURE
   is a plain identifier that CreateProcedureStatement checks. A procedure has no RETURNS clause: after the
   closing parenthesis and one word (RETURNS or LANGUAGE), the next token is a type for a function and an
   identifier, the language name, for a procedure. No form of field_type starts with an identifier, so one
   token of lookahead tells the two apart. */
create_procedure_stmt : TCREATE TIDENTIFIER any_identifier LPAREN function_params RPAREN TIDENTIFIER TIDENTIFIER TAS TDOLLARQUOTED
                        { $$.n = CreateProcedureStatement($2.s, null, $3.n, $5.n, $7.s, $8.s, $10.s); }
                      | TCREATE TOR TIDENTIFIER TIDENTIFIER any_identifier LPAREN function_params RPAREN TIDENTIFIER TIDENTIFIER TAS TDOLLARQUOTED
                        { $$.n = CreateProcedureStatement($4.s, $3.s, $5.n, $7.n, $9.s, $10.s, $12.s); }
                      ;

alter_function_stmt : TALTER TIDENTIFIER any_identifier TIDENTIFIER TTO any_identifier
                      { $$.n = AlterFunctionOwnerStatement($2.s, $3.n, $4.s, $6.n); }
                    ;


/* CALL <procedure>(<args>). CALL is a plain identifier checked in CallStatement, like FLUSH and
   CANCEL. The procedure name is a bare TIDENTIFIER, not any_identifier: after two identifiers the
   next token alone decides between FLUSH SESSIONS (end of input), CANCEL QUERY (a string) and CALL
   (an opening parenthesis), with no reduction to choose first. No other statement has a quoted name as
   its second token, so CALL `order`() takes escaped_identifier. The arguments reuse the function-call
   argument list. */
call_stmt : TIDENTIFIER TIDENTIFIER LPAREN RPAREN { $$.n = CallStatement($1.s, $2.s, null); }
          | TIDENTIFIER TIDENTIFIER LPAREN fcall_argument_list RPAREN { $$.n = CallStatement($1.s, $2.s, $4.n); }
          | TIDENTIFIER escaped_identifier LPAREN RPAREN { $$.n = CallStatement($1.s, $2.n.yytext, null); }
          | TIDENTIFIER escaped_identifier LPAREN fcall_argument_list RPAREN { $$.n = CallStatement($1.s, $2.n.yytext, $4.n); }
          ;

identifier_index_list : identifier_index_list TCOMMA identifier_index { $$.n = new(NodeType.IndexIdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                      | identifier_index { $$.n = $1.n; $$.s = $1.s; }
                      ;

identifier_index : any_identifier { $$.n = $1.n; $$.s = $1.s; }
                 | any_identifier TASC { $$.n = new(NodeType.IndexIdentifierAsc, $1.n, null, null, null, null, null, null, null); }
                 | any_identifier TDESC { $$.n = new(NodeType.IndexIdentifierDesc, $1.n, null, null, null, null, null, null, null); }
                 ;

/* The key list of an ordered index that may hold expressions: CREATE INDEX, ALTER TABLE ... ADD INDEX
   and the inline KEY / UNIQUE KEY of CREATE TABLE, which SHOW CREATE TABLE prints. An element is a
   column, a parenthesized expression, or a function call without the extra parentheses, as in
   PostgreSQL; each takes ASC or DESC. The primary key, INCLUDE and GIN lists keep identifier_index_list,
   so an expression there is a syntax error. An IndexExpression node holds the expression in leftAst and
   the direction word in its text; the ticket builder reads ((col)) as the plain column col. */
index_element_list : index_element_list TCOMMA index_element { $$.n = new(NodeType.IndexIdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                   | index_element { $$.n = $1.n; $$.s = $1.s; }
                   ;

index_element : identifier_index { $$.n = $1.n; $$.s = $1.s; }
              | LPAREN condition RPAREN { $$.n = new(NodeType.IndexExpression, $2.n, null, null, null, null, null, null, null); }
              | LPAREN condition RPAREN TASC { $$.n = new(NodeType.IndexExpression, $2.n, null, null, null, null, null, null, "ASC"); }
              | LPAREN condition RPAREN TDESC { $$.n = new(NodeType.IndexExpression, $2.n, null, null, null, null, null, null, "DESC"); }
              | fcall_expr { $$.n = new(NodeType.IndexExpression, $1.n, null, null, null, null, null, null, null); }
              | fcall_expr TASC { $$.n = new(NodeType.IndexExpression, $1.n, null, null, null, null, null, null, "ASC"); }
              | fcall_expr TDESC { $$.n = new(NodeType.IndexExpression, $1.n, null, null, null, null, null, null, "DESC"); }
              ;

select_table : from_clause { $$.n = $1.n; $$.s = $1.s; }
             ;

from_clause : explicit_join_from
            | comma_join_from
            | table_reference { $$.n = $1.n; $$.s = $1.s; }
            ;

/* A join node carries its kind as a fixed word in yytext (see JoinAstKind); a null yytext reads
   as an inner join, so a node built by code that predates the outer-join forms is still inner.
   A cross join has no ON clause, so its node carries a null extendedOne.

   The semantic value .s of a table_reference, and of a chain, is the bare implicit alias of the
   table that sits before the next keyword ("a full JOIN b" -> "full"), or null when the alias was
   written with AS, was quoted, or is absent. FULL is a plain identifier (MATCH FULL needs it), so
   "a FULL JOIN b" lexes as that alias form; the bare-JOIN productions hand the word to
   JoinAstKind.RejectFullJoin, which refuses it. An explicit or quoted alias is never refused,
   and neither is a bare alias before INNER, LEFT or RIGHT, where no FULL form exists. */
explicit_join_from : table_reference TJOIN table_reference TON condition
                   { JoinAstKind.RejectFullJoin($1.s); $$.n = new(NodeType.Join, $1.n, $3.n, $5.n, null, null, null, null, JoinAstKind.Write(JoinAstKind.Kind.Inner)); $$.s = $3.s; }
                   | table_reference join_op table_reference TON condition
                   { $$.n = new(NodeType.Join, $1.n, $3.n, $5.n, null, null, null, null, $2.s); $$.s = $3.s; }
                   | explicit_join_from TJOIN table_reference TON condition
                   { JoinAstKind.RejectFullJoin($1.s); $$.n = new(NodeType.Join, $1.n, $3.n, $5.n, null, null, null, null, JoinAstKind.Write(JoinAstKind.Kind.Inner)); $$.s = $3.s; }
                   | explicit_join_from join_op table_reference TON condition
                   { $$.n = new(NodeType.Join, $1.n, $3.n, $5.n, null, null, null, null, $2.s); $$.s = $3.s; }
                   | table_reference TCROSS TJOIN table_reference
                   { $$.n = new(NodeType.Join, $1.n, $4.n, null, null, null, null, null, JoinAstKind.Write(JoinAstKind.Kind.Cross)); $$.s = $4.s; }
                   | explicit_join_from TCROSS TJOIN table_reference
                   { $$.n = new(NodeType.Join, $1.n, $4.n, null, null, null, null, null, JoinAstKind.Write(JoinAstKind.Kind.Cross)); $$.s = $4.s; }
                   | table_reference TOUTER TJOIN table_reference TON condition
                   { JoinAstKind.RejectOuterJoinWithoutSide($1.s); }
                   ;

comma_join_from : table_reference TCOMMA comma_table_list
                { $$.n = new(NodeType.CommaJoin, $1.n, $3.n, null, null, null, null, null, null); }
                ;

comma_table_list : comma_table_list TCOMMA table_reference
                 { $$.n = new(NodeType.CommaJoinTableList, $1.n, $3.n, null, null, null, null, null, null); }
                 | table_reference { $$.n = $1.n; $$.s = $1.s; }
                 ;

join_op : TINNER TJOIN { $$.s = JoinAstKind.Write(JoinAstKind.Kind.Inner); }
        | TLEFT TJOIN { $$.s = JoinAstKind.Write(JoinAstKind.Kind.Left); }
        | TLEFT TOUTER TJOIN { $$.s = JoinAstKind.Write(JoinAstKind.Kind.Left); }
        | TRIGHT TJOIN { $$.s = JoinAstKind.Write(JoinAstKind.Kind.Right); }
        | TRIGHT TOUTER TJOIN { $$.s = JoinAstKind.Write(JoinAstKind.Kind.Right); }
        ;

/* .s carries the bare implicit alias word (see explicit_join_from), null for every other form. */
table_reference : table_name opt_table_alias opt_table_hint
                { $$.n = new(NodeType.TableReference, $1.n, $2.n, $3.n, null, null, null, null, null); $$.s = $2.s; }
                | table_function_reference { $$.n = $1.n; $$.s = $1.s; }
                | derived_table_reference { $$.n = $1.n; $$.s = $1.s; }
                | TLATERAL derived_table_reference { $$.n = LateralAst.Mark($2.n); $$.s = $2.s; }
                | TLATERAL table_function_reference { $$.n = $2.n; $$.s = $2.s; }
                | values_table_reference { $$.n = $1.n; $$.s = $1.s; }
                | TLATERAL values_table_reference { $$.n = LateralAst.Mark($2.n); $$.s = $2.s; }
                ;

/* A VALUES list as a relation: (VALUES (1, 'a'), (2, 'b')) AS v (id, k). The alias is required, as in
   PostgreSQL 16; without a column list the columns are column1, column2, .... The rows use the INSERT row
   grammar. ValuesAst.Relation writes the list as a derived table over a UNION ALL of FROM-less SELECTs, so
   it works in every relation slot and after LATERAL with the derived-table code. */
values_table_reference : LPAREN TVALUES insert_batch_list RPAREN derived_table_alias
                       { $$.n = ValuesAst.Relation($3.n, $5.n, null); $$.s = $5.s; }
                       | LPAREN TVALUES insert_batch_list RPAREN TAS any_identifier LPAREN table_function_column_list RPAREN
                       { $$.n = ValuesAst.Relation($3.n, $6.n, $8.n); $$.s = null; }
                       | LPAREN TVALUES insert_batch_list RPAREN identifier LPAREN table_function_column_list RPAREN
                       { $$.n = ValuesAst.Relation($3.n, $5.n, $7.n); $$.s = $5.n.yytext; }
                       ;

/* A function call in FROM (generate_series(1, 10) AS i). The parenthesis after the name is what
   tells it apart from a table name: a table reference is never followed by one. The function name is
   a plain identifier and is resolved later, by TableFunctionRegistry. leftAst = the name, rightAst =
   the argument list (null for an empty list), extendedOne = the alias, extendedTwo = the column-alias
   list of AS t(n), or null. A call whose arguments name a column is LATERAL, with or without the
   keyword, as in PostgreSQL; LateralAst.FunctionInFrom wraps it in a LATERAL derived table. */
table_function_reference : identifier LPAREN fcall_argument_list RPAREN table_function_alias
                         { $$.n = LateralAst.FunctionInFrom(new(NodeType.TableFunctionReference, $1.n, $3.n, $5.n, $5.n?.leftAst, null, null, null, null)); $$.s = $5.s; }
                         | identifier LPAREN RPAREN table_function_alias
                         { $$.n = new(NodeType.TableFunctionReference, $1.n, null, $4.n, $4.n?.leftAst, null, null, null, null); $$.s = $4.s; }
                         ;

/* The alias of a table function. AS t(n) names the relation t and its column n; the column list hangs
   off the alias node's leftAst, which an identifier never otherwise uses, and the reference above
   lifts it into its own slot. */
table_function_alias : opt_table_alias { $$.n = $1.n; $$.s = $1.s; }
                     | TAS any_identifier LPAREN table_function_column_list RPAREN
                     { $$.n = new(NodeType.Identifier, $4.n, null, null, null, null, null, null, $2.n.yytext); $$.s = null; }
                     | identifier LPAREN table_function_column_list RPAREN
                     { $$.n = new(NodeType.Identifier, $3.n, null, null, null, null, null, null, $1.n.yytext); $$.s = $1.n.yytext; }
                     ;

table_function_column_list : table_function_column_list TCOMMA any_identifier
                           { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                           | any_identifier { $$.n = $1.n; $$.s = $1.s; }
                           ;

/* AS t(c1, c2) names the columns of the derived table, as in PostgreSQL. The list hangs off
   extendedThree; a list shorter than the query's columns renames the first ones only. */
derived_table_reference : query_expr derived_table_alias
                { $$.n = new(NodeType.DerivedTableReference, $1.n, $2.n, null, null, null, null, null, null); $$.s = $2.s; }
                | query_expr TAS any_identifier LPAREN table_function_column_list RPAREN
                { $$.n = new(NodeType.DerivedTableReference, $1.n, $3.n, null, null, $5.n, null, null, null); $$.s = null; }
                | query_expr identifier LPAREN table_function_column_list RPAREN
                { $$.n = new(NodeType.DerivedTableReference, $1.n, $2.n, null, null, $4.n, null, null, null); $$.s = $2.n.yytext; }
                ;

derived_table_alias : TAS any_identifier { $$.n = $2.n; $$.s = null; }
                    | identifier { $$.n = $1.n; $$.s = $1.n.yytext; }
                    | escaped_identifier { $$.n = $1.n; $$.s = null; }
                    | qualified_identifier { $$.n = $1.n; $$.s = null; }
                    ;

table_name : any_identifier { $$.n = $1.n; $$.s = $1.s; }
           ;

opt_table_alias : TAS any_identifier { $$.n = $2.n; $$.s = null; }
                | identifier { $$.n = $1.n; $$.s = $1.n.yytext; }
                | escaped_identifier { $$.n = $1.n; $$.s = null; }
                | qualified_identifier { $$.n = $1.n; $$.s = null; }
                | { $$.n = null; $$.s = null; }
                ;

opt_table_hint : TAT LBRACE identifier TEQUALS identifier RBRACE
               {
                 // The at-brace hint with a cache key is an accepted alias of the bare cache hint;
                 // any other key (e.g. FORCE_INDEX) stays an index-style table hint resolved later.
                 if ($3.n.yytext!.Equals("cache", System.StringComparison.OrdinalIgnoreCase))
                     $$.n = new(NodeType.CacheHint, null, null, null, null, null, null, null, $5.n.yytext);
                 else
                     $$.n = new(NodeType.IdentifierWithOpts, null, $3.n, $5.n, null, null, null, null, null);
               }
               | TAT LBRACE identifier TEQUALS identifier TCOMMA cache_hint_options RBRACE
               {
                 // ttl/strict options are only meaningful for the cache hint, never for FORCE_INDEX.
                 if (!$3.n.yytext!.Equals("cache", System.StringComparison.OrdinalIgnoreCase))
                     throw new CamusDB.Core.CamusDBException(
                         CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                         "Table hint options (ttl, strict) are only valid for the cache hint; got '" + $3.n.yytext + "'");
                 $$.n = new(NodeType.CacheHint, $7.n, null, null, null, null, null, null, $5.n.yytext);
               }
               | LBRACE cache_hint_spec RBRACE
               { $$.n = $2.n; }
               | { $$.n = null; }
               ;

/* {cache=name} or {cache=name, ttl=30s} or {cache=name, strict} or combinations.
 *
 * NodeType.CacheHint layout:
 *   yytext      = cache name, verbatim (case-folded to lower-case later, where the hint is consumed in SelectQueryCreator)
 *   leftAst     = option list: ExprList tree of option nodes, single option node, or null
 *
 * Option nodes:
 *   NodeType.String  with yytext="strict"  — strict validation flag
 *   NodeType.Integer with yytext=<ms>      — per-hint TTL override, always stored as milliseconds
 *
 * TTL format: ttl=<N><unit> where unit is ms | s | m | h, or bare ttl=<N> (milliseconds).
 * The grammar normalises every form to milliseconds before storing in yytext, so the
 * SelectQueryCreator / CollectCacheHintOptions path always reads plain integer milliseconds.
 * Valid range: 1 … 2147483647 ms. ttl=0 and overflow both produce a CamusDBException.
 */
cache_hint_spec : TIDENTIFIER TEQUALS identifier
               {
                 if (!$1.s.Equals("cache", System.StringComparison.OrdinalIgnoreCase))
                     throw new CamusDB.Core.CamusDBException(
                         CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                         "Unknown table hint '" + $1.s + "'. Supported: {cache=name}");
                 $$.n = new(NodeType.CacheHint, null, null, null, null, null, null, null, $3.n.yytext);
               }
               | TIDENTIFIER TEQUALS identifier TCOMMA cache_hint_options
               {
                 if (!$1.s.Equals("cache", System.StringComparison.OrdinalIgnoreCase))
                     throw new CamusDB.Core.CamusDBException(
                         CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                         "Unknown table hint '" + $1.s + "'. Supported: {cache=name}");
                 $$.n = new(NodeType.CacheHint, $5.n, null, null, null, null, null, null, $3.n.yytext);
               }
               ;

cache_hint_options : cache_hint_option { $$.n = $1.n; }
                   | cache_hint_options TCOMMA cache_hint_option
                   { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
                   ;

cache_hint_option : TIDENTIFIER
                  {
                    if (!$1.s.Equals("strict", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Unknown cache hint option '" + $1.s + "'. Supported: ttl=<value><unit>, strict");
                    $$.n = new(NodeType.String, null, null, null, null, null, null, null, "strict");
                  }
                  | TIDENTIFIER TEQUALS TDIGIT
                  {
                    if (!$1.s.Equals("ttl", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Unknown cache hint option '" + $1.s + "'. Supported: ttl=<value><unit>, strict");
                    if (!long.TryParse($3.s, out long ttlBareMs) || ttlBareMs <= 0 || ttlBareMs > int.MaxValue)
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "ttl value must be between 1 and " + int.MaxValue + " (milliseconds); got: " + $3.s);
                    $$.n = new(NodeType.Integer, null, null, null, null, null, null, null, ttlBareMs.ToString());
                  }
                  | TIDENTIFIER TEQUALS TDIGIT TIDENTIFIER
                  {
                    if (!$1.s.Equals("ttl", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Unknown cache hint option '" + $1.s + "'. Supported: ttl=<value><unit>, strict");
                    if (!long.TryParse($3.s, out long ttlRaw) || ttlRaw <= 0 || ttlRaw > int.MaxValue)
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "ttl value must be a positive integer no greater than " + int.MaxValue + "; got: " + $3.s);
                    // ttlRaw is bounded to int.MaxValue above, so the unit multiplication cannot
                    // overflow Int64 (max int.MaxValue * 3_600_000 stays well within long); the
                    // post-multiply check enforces the true millisecond ceiling.
                    long ttlUnitMs = $4.s.ToLowerInvariant() switch {
                        "ms" => ttlRaw,
                        "s"  => ttlRaw * 1000L,
                        "m"  => ttlRaw * 60_000L,
                        "h"  => ttlRaw * 3_600_000L,
                        _    => throw new CamusDB.Core.CamusDBException(
                                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                    "Unknown ttl unit '" + $4.s + "'. Supported: ms, s, m, h"),
                    };
                    if (ttlUnitMs > int.MaxValue)
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "ttl value exceeds maximum (" + int.MaxValue + " ms); got: " + $3.s + $4.s);
                    $$.n = new(NodeType.Integer, null, null, null, null, null, null, null, ttlUnitMs.ToString());
                  }
                  | TIDENTIFIER TEQUALS identifier
                  {
                    if ($1.s.Equals("ttl", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "cache hint option 'ttl' requires an integer value, optionally with a unit (ms, s, m, h); got: " + $3.n.yytext);
                    throw new CamusDB.Core.CamusDBException(
                        CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                        "Unknown cache hint option '" + $1.s + "'. Supported: ttl=<value><unit>, strict");
                  }
                  ;

create_table_item_list : create_table_item_list TCOMMA create_table_item { $$.n = new(NodeType.CreateTableItemList, $1.n, $3.n, null, null, null, null, null, null); }
                       | create_table_item_list TCOMMA create_table_inline_constraint { $$.n = new(NodeType.CreateTableItemList, $1.n, $3.n, null, null, null, null, null, null); }
                       | create_table_item { $$.n = $1.n; $$.s = $1.s; }
                       ;

create_table_inline_constraint : TCONSTRAINT any_identifier TPRIMARY TKEY LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.CreateTableConstraintPrimaryKey, $6.n, null, null, null, null, null, null, null); }
                               | TCONSTRAINT TSTRING TPRIMARY TKEY LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.CreateTableConstraintPrimaryKey, $6.n, null, null, null, null, null, null, null); }
                               | TPRIMARY TKEY LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.CreateTableConstraintPrimaryKey, $4.n, null, null, null, null, null, null, null); }
                               | TKEY any_identifier LPAREN index_element_list RPAREN index_include_clause opt_inline_comment { $$.n = new(NodeType.CreateTableConstraintMultiIndex, $2.n, $4.n, $6.n, $7.n, null, null, null, null); }
                               /* INVERTED INDEX name (col), the CockroachDB inline form: a GIN index, which
                                  SHOW CREATE TABLE renders this way. "gin" in the text marks it. */
                               | TIDENTIFIER TINDEX any_identifier LPAREN identifier_index_list RPAREN opt_inline_comment { $$.n = new(NodeType.CreateTableConstraintMultiIndex, $3.n, $5.n, null, $7.n, null, null, null, InvertedIndexWord($1.s)); }
                               | TUNIQUE TKEY any_identifier LPAREN index_element_list RPAREN index_include_clause opt_inline_comment { $$.n = new(NodeType.CreateTableConstraintUniqueIndex, $3.n, $5.n, $7.n, $8.n, null, null, null, null); }
                               | TCONSTRAINT any_identifier TCHECK LPAREN condition RPAREN { $$.n = new(NodeType.CreateTableConstraintCheck, $5.n, null, null, null, null, null, null, $2.n.yytext); }
                               | TCHECK LPAREN condition RPAREN { $$.n = new(NodeType.CreateTableConstraintCheck, $3.n, null, null, null, null, null, null, null); }
                               | fk_table_constraint { $$.n = $1.n; }
                               | TCONSTRAINT any_identifier fk_table_constraint { $3.n.yytext = $2.n.yytext; $$.n = $3.n; }
                               ;

/* FOREIGN KEY (cols) REFERENCES table [(cols)] [clauses]. The table-level form is always followed by
   a comma, a closing parenthesis or the end of the statement, so its clauses can form one list here
   without any ambiguity. The column-level form cannot do that; see create_table_field_constraint. */
fk_table_constraint : TFOREIGN TKEY LPAREN fk_column_list RPAREN TREFERENCES any_identifier opt_fk_ref_columns opt_fk_clauses
                      { $$.n = new(NodeType.CreateTableConstraintForeignKey, $4.n, $7.n, $8.n, $9.n, null, null, null, null); }
                    ;

/* A plain list of column names. Unlike identifier_index_list it takes no ASC/DESC: a foreign key
   has no direction. Built from IndexIdentifierList nodes so the executor's list walkers apply. */
fk_column_list : fk_column_list TCOMMA any_identifier { $$.n = new(NodeType.IndexIdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
               | any_identifier { $$.n = $1.n; $$.s = $1.s; }
               ;

/* No list means the parent's primary key, as in PostgreSQL. */
opt_fk_ref_columns : LPAREN fk_column_list RPAREN { $$.n = $2.n; }
                   | { $$.n = null; }
                   ;

opt_fk_clauses : fk_clause_list { $$.n = $1.n; }
               | { $$.n = null; }
               ;

fk_clause_list : fk_clause_list fk_clause { $$.n = new(NodeType.ForeignKeyOptionList, $1.n, $2.n, null, null, null, null, null, null); }
               | fk_clause { $$.n = $1.n; }
               ;

fk_clause : fk_option { $$.n = $1.n; }
          | TIDENTIFIER TIDENTIFIER { $$.n = ForeignKeyMatchOption($1.s, $2.s); }
          ;

/* The clauses a foreign key accepts in both positions. MATCH is not here: at column level it
   shares its first token with STORAGE and GENERATED, so it rides their two-word production.
   The single-word actions (RESTRICT, CASCADE) are in fk_option, so their check knows whether they
   follow ON DELETE or ON UPDATE. MySQL's column clause ON UPDATE CURRENT_TIMESTAMP gets its own error. */
fk_option : TON TDELETE TIDENTIFIER { $$.n = ForeignKeyOption("on_delete", ForeignKeyActionWord($3.s)); }
          | TON TDELETE clock_word { $$.n = ForeignKeyOption("on_delete", ForeignKeyActionWord($3.s)); }
          | TON TDELETE fk_keyword_action { $$.n = ForeignKeyOption("on_delete", $3.s); }
          | TON TUPDATE TIDENTIFIER { $$.n = ForeignKeyOption("on_update", ForeignKeyUpdateActionWord($3.s)); }
          | TON TUPDATE clock_word { $$.n = ForeignKeyOption("on_update", ForeignKeyUpdateActionWord($3.s)); }
          | TON TUPDATE fk_keyword_action { $$.n = ForeignKeyOption("on_update", $3.s); }
          | TDEFERRABLE { $$.n = ForeignKeyOption("deferrable", "true"); }
          | TNOT TDEFERRABLE { $$.n = ForeignKeyOption("deferrable", "false"); }
          | TINITIALLY TIDENTIFIER { $$.n = ForeignKeyInitiallyOption($2.s); }
          ;

fk_keyword_action : TNOACTION { $$.s = "no_action"; }
                  | TSET TNULL { $$.s = "set_null"; }
                  | TSET TDEFAULT { $$.s = "set_default"; }
                  ;

create_table_item : any_identifier field_type { $$.n = new(NodeType.CreateTableItem, $1.n, $2.n, null, null, null, null, null, null); }
                  | any_identifier field_type create_table_field_constraint_list { $$.n = new(NodeType.CreateTableItem, $1.n, $2.n, $3.n, null, null, null, null, null); }
                  /* A type written as a plain identifier: SERIAL / BIGSERIAL, JSONB / JSON and BIGINT.
                     SERIAL is a declaration shorthand, not a storage type: it resolves to int64 plus
                     an identity constraint, so no ColumnType member is spent on spelling a default.
                     JSONB is a real type whose words stay identifiers, and BIGINT is another spelling
                     of INT64. No field_type alternative begins with an identifier, so all five words
                     stay usable as table and column names. */
                  | any_identifier TIDENTIFIER
                    {
                      $$.n = ColumnFromTypeWord($1.n, $2.s, null);
                    }
                  | any_identifier TIDENTIFIER create_table_field_constraint_list
                    {
                      $$.n = ColumnFromTypeWord($1.n, $2.s, $3.n);
                    }
                  ;

create_table_constraint_list : TPRIMARY TKEY LPAREN identifier_index_list RPAREN { $$.n = new(NodeType.CreateTableConstraintPrimaryKey, $4.n, null, null, null, null, null, null, null); }
                             ;

create_table_field_constraint_list : create_table_field_constraint_list create_table_field_constraint { $$.n = new(NodeType.CreateTableFieldConstraintList, $1.n, $2.n, null, null, null, null, null, null); }
                                   | create_table_field_constraint { $$.n = $1.n; $$.s = $1.s; }
                                   ;

create_table_field_constraint : TNULL { $$.n = NodeAst.ConstraintNull; }
                        | TNOT TNULL { $$.n = NodeAst.ConstraintNotNull; }
                        | TCONSTRAINT any_identifier TNOT TNULL { $$.n = new(NodeType.ConstraintNotNullNamed, null, null, null, null, null, null, null, $2.n.yytext); }
						| TPRIMARY TKEY { $$.n = NodeAst.ConstraintPrimaryKey; }
                        | TUNIQUE { $$.n = NodeAst.ConstraintUnique; }
                        /* The parentheses delimit the default, so it can be any expression, as in a CHECK.
                           GetColumnConstraintList decides what a default may hold: no column, subquery,
                           window function or parameter, and a volatile call only on its own. */
                        | TDEFAULT LPAREN condition RPAREN { $$.n = new(NodeType.ConstraintDefault, $3.n, null, null, null, null, null, null, null); }
                        /* One function call needs no parentheses around it: DEFAULT now(), DEFAULT
                           CURRENT_TIMESTAMP and DEFAULT nextval('s'), the forms that PostgreSQL and MySQL
                           dumps write. The call delimits itself, so no constraint after it is read as part
                           of the default. It builds the same node as the form with parentheses. */
                        | TDEFAULT fcall_expr { $$.n = new(NodeType.ConstraintDefault, $2.n, null, null, null, null, null, null, null); }
                        | TUSING LPAREN condition RPAREN { $$.n = new(NodeType.ConstraintUsing, $3.n, null, null, null, null, null, null, null); }
                        | TCHECK LPAREN condition RPAREN { $$.n = new(NodeType.ConstraintCheck, $3.n, null, null, null, null, null, null, null); }
                        | TCOMMENT string { $$.n = new(NodeType.ConstraintComment, $2.n, null, null, null, null, null, null, null); }
                        /* REFERENCES and each of its clauses are separate column constraints. A clause
                           tail after REFERENCES would be ambiguous: in "REFERENCES t NOT NULL" the NOT
                           could start NOT DEFERRABLE or NOT NULL. The executor attaches each clause to
                           the REFERENCES before it on the same column. */
                        | TREFERENCES any_identifier opt_fk_ref_columns { $$.n = new(NodeType.ConstraintForeignKey, $2.n, $3.n, null, null, null, null, null, null); }
                        | TCONSTRAINT any_identifier TREFERENCES any_identifier opt_fk_ref_columns { $$.n = new(NodeType.ConstraintForeignKey, $4.n, $5.n, null, null, null, null, null, $2.n.yytext); }
                        | fk_option { $$.n = $1.n; }
                        /* Two shapes share this production because they share their first two
                           tokens: STORAGE <mode>, and GENERATED ALWAYS AS IDENTITY. Splitting them
                           into separate productions would make the choice depend on a token the
                           parser has not read yet, which LALR(1) can only resolve by guessing. */
                        | TIDENTIFIER TIDENTIFIER opt_as_identity
                          {
                            if ($3.s is not null)
                            {
                                if (!string.Equals($1.s, "generated", System.StringComparison.OrdinalIgnoreCase) ||
                                    !string.Equals($2.s, "always", System.StringComparison.OrdinalIgnoreCase))
                                    throw new CamusDB.Core.CamusDBException(
                                        CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                        "Expected: GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY, got '" + $1.s + " " + $2.s + " AS " + $3.s + "'");
                                $$.n = NodeAst.ConstraintIdentityAlways;
                            }
                            else if (string.Equals($1.s, "match", System.StringComparison.OrdinalIgnoreCase))
                            {
                                $$.n = ForeignKeyMatchOption($1.s, $2.s);
                            }
                            else
                            {
                                if (!string.Equals($1.s, "storage", System.StringComparison.OrdinalIgnoreCase))
                                    throw new CamusDB.Core.CamusDBException(
                                        CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                        "Expected a column constraint, got '" + $1.s + " " + $2.s + "'");
                                $$.n = new(NodeType.ConstraintStorage, null, null, null, null, null, null, null, $2.s);
                            }
                          }
                        | TIDENTIFIER TBY TDEFAULT TAS TIDENTIFIER
                          {
                            if (!string.Equals($1.s, "generated", System.StringComparison.OrdinalIgnoreCase) ||
                                !string.Equals($5.s, "identity", System.StringComparison.OrdinalIgnoreCase))
                                throw new CamusDB.Core.CamusDBException(
                                    CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                                    "Expected: GENERATED BY DEFAULT AS IDENTITY, got '" + $1.s + " BY DEFAULT AS " + $5.s + "'");
                            $$.n = NodeAst.ConstraintIdentityByDefault;
                          }
                        ;

/* The tail of GENERATED ALWAYS AS IDENTITY. Empty means the two words before it were something
   else — today that is only STORAGE <mode>. */
opt_as_identity : TAS TIDENTIFIER
                  {
                    if (!string.Equals($2.s, "identity", System.StringComparison.OrdinalIgnoreCase))
                        throw new CamusDB.Core.CamusDBException(
                            CamusDB.Core.CamusDBErrorCodes.InvalidInput,
                            "Expected: GENERATED ALWAYS AS IDENTITY, got 'AS " + $2.s + "'");
                    $$.s = $2.s;
                  }
                | { $$.s = null; }
                ;

field_type : TTYPE_OBJECT_ID { $$.n = NodeAst.TypeObjectId; }
           | TTYPE_STRING { $$.n = NodeAst.TypeString; }
           | TTYPE_STRING LPAREN TDIGIT RPAREN { $$.n = new(NodeType.TypeStringSized, null, null, null, null, null, null, null, $3.s); }
           | TTYPE_INT64 { $$.n = NodeAst.TypeInteger64; }
           | TTYPE_INT16 { $$.n = NodeAst.TypeInteger16; }
           | TTYPE_INT32 { $$.n = NodeAst.TypeInteger32; }
           /* INTEGER has its own token rather than sharing TTYPE_INT32 with INT, but it names the same
              type everywhere a type is written: a column, ADD COLUMN, CAST, :: and an ARRAY element. */
           | TINTEGER { $$.n = NodeAst.TypeInteger32; }
           | TTYPE_FLOAT64 { $$.n = NodeAst.TypeFloat64; }
           | TTYPE_BOOL { $$.n = NodeAst.TypeBool; }
           | TTYPE_FLOAT32 { $$.n = NodeAst.TypeFloat32; }
           | TTYPE_BYTES { $$.n = NodeAst.TypeBytes; }
           | TTYPE_BYTES LPAREN TDIGIT RPAREN { $$.n = new(NodeType.TypeBytesSized, null, null, null, null, null, null, null, $3.s); }
           | TTYPE_DATE { $$.n = NodeAst.TypeDate; }
           | TTYPE_DATETIME { $$.n = NodeAst.TypeDateTime; }
           | TTYPE_UUID { $$.n = NodeAst.TypeUuid; }
           | TTYPE_NUMERIC { $$.n = NodeAst.TypeNumeric; }
           | TTYPE_NUMERIC LPAREN TDIGIT RPAREN { $$.n = NodeAst.RejectParameterizedNumeric(); }
           | TTYPE_NUMERIC LPAREN TDIGIT TCOMMA TDIGIT RPAREN { $$.n = NodeAst.RejectParameterizedNumeric(); }
           | TTYPE_ARRAY LPAREN field_type RPAREN { $$.n = new(NodeType.TypeArray, $3.n, null, null, null, null, null, null, null); }
           /* BIGINT is a plain identifier, so it reaches an element type by this rule. */
           | TTYPE_ARRAY LPAREN TIDENTIFIER RPAREN { $$.n = new(NodeType.TypeArray, ArrayElementTypeFromWord($3.s), null, null, null, null, null, null, null); }
           ;

cast_target_type : field_type { $$.n = $1.n; $$.s = $1.s; }
                 | TDOUBLE { $$.n = NodeAst.TypeFloat64; }
                 | TIDENTIFIER { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, $$.s.ToLowerInvariant()); }
                 ;

update_list : update_list TCOMMA update_item { $$.n = new(NodeType.UpdateList, $1.n, $3.n, null, null, null, null, null, null); }
		    | update_item { $$.n = $1.n; $$.s = $1.s; }
		    ;

update_item : any_identifier TEQUALS expr { $$.n = new(NodeType.UpdateItem, $1.n, $3.n, null, null, null, null, null, null); }
			;

select_field_list : select_field_list TCOMMA select_field_item { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                  | select_field_item { $$.n = $1.n; $$.s = $1.s; }
                  ;

select_field_item  : expr { $$.n = $1.n; $$.s = $1.s; }
                   | expr TAS any_identifier { $$.n = new(NodeType.ExprAlias, $1.n, $3.n, null, null, null, null, null, null); }             
                   /* After AS, only a name can follow, so a clock word is the name of the result column. */
                   | expr TAS clock_word { $$.n = new(NodeType.ExprAlias, $1.n, ClockCall.Name($3.s), null, null, null, null, null, null); }
                   /* t.*: every column of the source t. The statement entry points write it out as the
                      columns of t before the bind (QualifiedStarExpander). It takes no alias. */
                   | any_identifier TDOT TMULT { $$.n = new(NodeType.ExprQualifiedAllFields, null, null, null, null, null, null, null, $1.n.yytext); }
                   ;

select_limit_offset : int  { $$.n = $1.n; $$.s = $1.s; }
                    | placeholder { $$.n = $1.n; $$.s = $1.s; }
                    ;

insert_field_list  : insert_field_list TCOMMA insert_field_item { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
                   | insert_field_item { $$.n = $1.n; $$.s = $1.s; }
                   ;

insert_field_item  : any_identifier { $$.n = $1.n; $$.s = $1.s; }               
                   ;

values_list  : values_list TCOMMA values_item { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
			 | values_item { $$.n = $1.n; $$.s = $1.s; }
			 ;

values_item  : expr { $$.n = $1.n; $$.s = $1.s; }
             ;

order_list  : order_list TCOMMA order_item { $$.n = new(NodeType.IdentifierList, $1.n, $3.n, null, null, null, null, null, null); }
            | order_item { $$.n = $1.n; $$.s = $1.s; }
            ;

order_item  : expr { $$.n = $1.n; $$.s = $1.s; }
            | expr TASC { $$.n = new(NodeType.SortAsc, $1.n, $2.n, null, null, null, null, null, null); }
            | expr TDESC { $$.n = new(NodeType.SortDesc, $1.n, $2.n, null, null, null, null, null, null); }
            ;

condition : expr { $$.n = $1.n; $$.s = $1.s; }          
		  ;

expr       : equals_expr { $$.n = $1.n; }
           | not_equals_expr { $$.n = $1.n; }
           | less_than_expr { $$.n = $1.n; }
           | greater_than_expr { $$.n = $1.n; }
           | less_equals_than_expr { $$.n = $1.n; }
           | greater_equals_than_expr { $$.n = $1.n; }
           | between_expr { $$.n = $1.n; }
           | and_expr { $$.n = $1.n; }
           | or_expr { $$.n = $1.n; }
           | not_expr { $$.n = $1.n; }
           | negate_expr { $$.n = $1.n; }
           | not_between_expr { $$.n = $1.n; }
           | not_like_expr { $$.n = $1.n; }
           | not_ilike_expr { $$.n = $1.n; }
           | add_expr { $$.n = $1.n; }
           | sub_expr { $$.n = $1.n; }
           | mult_expr { $$.n = $1.n; }
           | div_expr { $$.n = $1.n; }
           | mod_expr { $$.n = $1.n; }
           | power_expr { $$.n = $1.n; }
           | concat_expr { $$.n = $1.n; }
           | bitwise_expr { $$.n = $1.n; }
           | json_op_expr { $$.n = $1.n; }
           | bit_not_expr { $$.n = $1.n; }
           | postfix_cast_expr { $$.n = $1.n; }
           | subscript_expr { $$.n = $1.n; }
           | like_expr { $$.n = $1.n; }
           | ilike_expr { $$.n = $1.n; }
           | regex_match_expr { $$.n = $1.n; }
           | regex_imatch_expr { $$.n = $1.n; }
           | regex_not_match_expr { $$.n = $1.n; }
           | regex_not_imatch_expr { $$.n = $1.n; }
           | simple_expr { $$.n = $1.n; }
           | group_paren_expr { $$.n = $1.n; }
           | fcall_expr { $$.n = $1.n; }
           | window_call_expr { $$.n = $1.n; }
           | cast_expr { $$.n = $1.n; }
           | from_argument_expr { $$.n = $1.n; }
           | trim_expr { $$.n = $1.n; }
           | position_expr { $$.n = $1.n; }
           | case_expr { $$.n = $1.n; }
           | projection_all { $$.n = $1.n; }
           | use_default_expr { $$.n = $1.n; }
           | is_null_expr { $$.n = $1.n; }
           | is_not_null_expr { $$.n = $1.n; }
           | is_true_expr { $$.n = $1.n; }
           | is_not_true_expr { $$.n = $1.n; }
           | is_false_expr { $$.n = $1.n; }
           | is_not_false_expr { $$.n = $1.n; }
           | is_distinct_from_expr { $$.n = $1.n; }
           | is_not_distinct_from_expr { $$.n = $1.n; }
           | in_subquery_expr { $$.n = $1.n; }
           | not_in_subquery_expr { $$.n = $1.n; }
           | exists_subquery_expr { $$.n = $1.n; }
           | scalar_subquery_expr { $$.n = $1.n; }
           ;

/* The bounds are `between_bound`, not the general `condition`, and that restriction is what keeps the
   grammar conflict-free. If a bound could be any condition it could itself be an `x AND y`, so after
   `x BETWEEN a AND b` with another AND/OR ahead the parser could not decide whether to finish the
   BETWEEN or fold `b AND c` into the upper bound — an ambiguity precedence cannot resolve, because it
   is a reduce/reduce tie between two complete rules rather than a shift-versus-reduce choice.
   Excluding the boolean operators from a bound removes the choice entirely: `x BETWEEN a AND b AND c`
   can only be `(x BETWEEN a AND b) AND c`, which is also SQL's rule that BETWEEN binds tighter than
   AND. A bound is therefore an arithmetic-level expression — literal, identifier, function call, CAST,
   CASE, scalar subquery, parenthesised expression, or those combined with the arithmetic, `||` and
   bitwise operators — matching the standard's "row value predicand". Anything boolean still works
   inside parentheses: the LPAREN delimits it, so `x BETWEEN (a AND b) AND c` parses. */
between_expr : condition TBETWEEN between_bound TAND between_bound { $$.n = new(NodeType.ExprBetween, $1.n, null, $3.n, $5.n, null, null, null, null); }
             ;

/* `x NOT BETWEEN a AND b` is NOT over the positive node (NodeAst.Not). Its bounds are between_bound
   for the same reason as between_expr's. */
not_between_expr : condition TNOT TBETWEEN between_bound TAND between_bound { $$.n = NodeAst.Not(new(NodeType.ExprBetween, $1.n, null, $4.n, $6.n, null, null, null, null)); }
                 ;

/* Arithmetic-level operand used only for BETWEEN bounds; see between_expr for why it exists. The
   arithmetic operators are duplicated here rather than shared with add_expr/sub_expr/mult_expr/div_expr
   because those take `condition` operands, which would re-admit the boolean forms this level exists to
   exclude. Operator precedence and associativity come from the same %left declarations, so a bound
   groups exactly as the equivalent expression would elsewhere. */
between_bound : simple_expr { $$.n = $1.n; }
              | group_paren_expr { $$.n = $1.n; }
              | fcall_expr { $$.n = $1.n; }
              | cast_expr { $$.n = $1.n; }
              | case_expr { $$.n = $1.n; }
              | scalar_subquery_expr { $$.n = $1.n; }
              | between_bound TADD between_bound { $$.n = new(NodeType.ExprAdd, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TMINUS between_bound { $$.n = new(NodeType.ExprSub, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TMULT between_bound { $$.n = new(NodeType.ExprMult, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TDIV between_bound { $$.n = new(NodeType.ExprDiv, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TMOD between_bound { $$.n = NodeAst.ModCall($1.n, $3.n); }
              | between_bound TCARET between_bound { $$.n = NodeAst.FunctionCall("pow", $1.n, $3.n); }
              | between_bound TCONCAT between_bound { $$.n = new(NodeType.ExprConcat, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TBITAND between_bound { $$.n = new(NodeType.ExprBitAnd, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TBITOR between_bound { $$.n = new(NodeType.ExprBitOr, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TBITXOR between_bound { $$.n = new(NodeType.ExprBitXor, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TSHIFTLEFT between_bound { $$.n = new(NodeType.ExprShiftLeft, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TSHIFTRIGHT between_bound { $$.n = new(NodeType.ExprShiftRight, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TREGEXMATCH between_bound { $$.n = new(NodeType.ExprRegexMatch, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TREGEXIMATCH between_bound { $$.n = new(NodeType.ExprRegexMatchCi, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TREGEXNOTMATCH between_bound { $$.n = new(NodeType.ExprRegexNotMatch, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TREGEXNOTIMATCH between_bound { $$.n = new(NodeType.ExprRegexNotMatchCi, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound TJSONFIELD between_bound { $$.n = NodeAst.FunctionCall("jsonb_object_field", $1.n, $3.n); }
              | between_bound TJSONFIELDTEXT between_bound { $$.n = NodeAst.FunctionCall("jsonb_object_field_text", $1.n, $3.n); }
              | between_bound TJSONPATH between_bound { $$.n = NodeAst.FunctionCall("jsonb_path_get", $1.n, $3.n); }
              | between_bound TJSONPATHTEXT between_bound { $$.n = NodeAst.FunctionCall("jsonb_path_get_text", $1.n, $3.n); }
              | between_bound TJSONCONTAINS between_bound { $$.n = NodeAst.FunctionCall("jsonb_contains", $1.n, $3.n); }
              | between_bound TJSONCONTAINEDBY between_bound { $$.n = NodeAst.FunctionCall("jsonb_contained", $1.n, $3.n); }
              | between_bound TJSONEXISTS between_bound { $$.n = NodeAst.FunctionCall("jsonb_exists", $1.n, $3.n); }
              | between_bound TJSONEXISTSANY between_bound { $$.n = NodeAst.FunctionCall("jsonb_exists_any", $1.n, $3.n); }
              | between_bound TJSONEXISTSALL between_bound { $$.n = NodeAst.FunctionCall("jsonb_exists_all", $1.n, $3.n); }
              | between_bound TJSONDELETEPATH between_bound { $$.n = NodeAst.FunctionCall("jsonb_delete_path", $1.n, $3.n); }
              | TMINUS between_bound %prec UMINUS { $$.n = NodeAst.Negate($2.n); }
              | TREGEXMATCH between_bound %prec UMINUS { $$.n = new(NodeType.ExprBitNot, $2.n, null, null, null, null, null, null, null); }
              | between_bound TCOLONCOLON cast_target_type { $$.n = new(NodeType.ExprCast, $1.n, $3.n, null, null, null, null, null, null); }
              | between_bound LBRACKET condition RBRACKET { $$.n = new(NodeType.ExprSubscript, $1.n, $3.n, null, null, null, null, null, null); }
              ;

and_expr  : condition TAND condition { $$.n = new(NodeType.ExprAnd, $1.n, $3.n, null, null, null, null, null, null); }
          ;

or_expr   : condition TOR condition { $$.n = new(NodeType.ExprOr, $1.n, $3.n, null, null, null, null, null, null); }
          ;

not_expr  : TNOT condition %prec NOTPREFIX { $$.n = new(NodeType.ExprNot, $2.n, null, null, null, null, null, null, null); }
          ;

/* Unary minus over any expression. NodeAst.Negate folds a numeric literal operand into a negative
   literal, so only a non-literal operand builds ExprNegate. The lexer already reads `-5` with no
   space as one literal token; this rule covers `-col`, `-(a + b)`, `- 5` and `- -5`. */
negate_expr : TMINUS condition %prec UMINUS { $$.n = NodeAst.Negate($2.n); }
            ;

/* The six comparisons build their node through NodeAst.Comparison, which also turns the quantified
   forms `x = ANY (...)`, `x = SOME (...)` and `x <> ALL (...)` into the membership test each one is.
   ANY, SOME and ALL are not tokens: they stay identifiers, so `ANY (tags)` reaches the action as an
   ordinary call, and a column may still be named any, some or all. */
equals_expr : condition TEQUALS condition { $$.n = NodeAst.Comparison(NodeType.ExprEquals, $1.n, $3.n); }
            ;

not_equals_expr : condition TNOTEQUALS condition { $$.n = NodeAst.Comparison(NodeType.ExprNotEquals, $1.n, $3.n); }
                ;

less_than_expr : condition TLESSTHAN condition { $$.n = NodeAst.Comparison(NodeType.ExprLessThan, $1.n, $3.n); }
               ;

greater_than_expr : condition TGREATERTHAN condition { $$.n = NodeAst.Comparison(NodeType.ExprGreaterThan, $1.n, $3.n); }
                  ;

greater_equals_than_expr : condition TGREATERTHANEQUALS condition { $$.n = NodeAst.Comparison(NodeType.ExprGreaterEqualsThan, $1.n, $3.n); }
                         ;

less_equals_than_expr : condition TLESSTHANEQUALS condition { $$.n = NodeAst.Comparison(NodeType.ExprLessEqualsThan, $1.n, $3.n); }
                      ;

add_expr  : condition TADD condition { $$.n = new(NodeType.ExprAdd, $1.n, $3.n, null, null, null, null, null, null); }
          ;

sub_expr  : condition TMINUS condition { $$.n = new(NodeType.ExprSub, $1.n, $3.n, null, null, null, null, null, null); }
          ;

mult_expr : condition TMULT condition { $$.n = new(NodeType.ExprMult, $1.n, $3.n, null, null, null, null, null, null); }
          ;

div_expr  : condition TDIV  condition { $$.n = new(NodeType.ExprDiv,  $1.n, $3.n, null, null, null, null, null, null); }
          ;

/* `a % b` is a call to mod(a, b), not a node of its own: one evaluator and one return-type rule then
   serve both spellings, so they cannot disagree about NULL, zero divisors, the sign of the result or
   integer-versus-float typing. The cost is cosmetic — a rendered view body or EXPLAIN shows mod(a, b). */
mod_expr  : condition TMOD condition { $$.n = NodeAst.ModCall($1.n, $3.n); }
          ;

/* `a || b` is concatenation, as in PostgreSQL, not the logical OR that MySQL reads by default. A
   NULL operand gives NULL, which is the difference from concat(), so it is a node of its own and
   not a call to concat(). */
concat_expr : condition TCONCAT condition { $$.n = new(NodeType.ExprConcat, $1.n, $3.n, null, null, null, null, null, null); }
            ;

/* The jsonb operators of PostgreSQL. They group left to right on the "any other operator" level (see the
   precedence table), so `doc -> 'a' ->> 'b' = 'x'` is `((doc -> 'a') ->> 'b') = 'x'`. Each one is a call to the function
   PostgreSQL defines it through (`@>` is jsonb_contains, `?` is jsonb_exists, `#-` is
   jsonb_delete_path), as `%` is a call to mod(): every walker already handles a call, and a view body
   renders the call form, which parses back to the same tree. `->` and `->>` take a key or an index
   and `#>` / `#>>` a path, which the functions tell apart by the operand's type. */
json_op_expr : condition TJSONFIELD condition { $$.n = NodeAst.FunctionCall("jsonb_object_field", $1.n, $3.n); }
             | condition TJSONFIELDTEXT condition { $$.n = NodeAst.FunctionCall("jsonb_object_field_text", $1.n, $3.n); }
             | condition TJSONPATH condition { $$.n = NodeAst.FunctionCall("jsonb_path_get", $1.n, $3.n); }
             | condition TJSONPATHTEXT condition { $$.n = NodeAst.FunctionCall("jsonb_path_get_text", $1.n, $3.n); }
             | condition TJSONCONTAINS condition { $$.n = NodeAst.FunctionCall("jsonb_contains", $1.n, $3.n); }
             | condition TJSONCONTAINEDBY condition { $$.n = NodeAst.FunctionCall("jsonb_contained", $1.n, $3.n); }
             | condition TJSONEXISTS condition { $$.n = NodeAst.FunctionCall("jsonb_exists", $1.n, $3.n); }
             | condition TJSONEXISTSANY condition { $$.n = NodeAst.FunctionCall("jsonb_exists_any", $1.n, $3.n); }
             | condition TJSONEXISTSALL condition { $$.n = NodeAst.FunctionCall("jsonb_exists_all", $1.n, $3.n); }
             | condition TJSONDELETEPATH condition { $$.n = NodeAst.FunctionCall("jsonb_delete_path", $1.n, $3.n); }
             ;

/* `a ^ b` is a call of pow, as in PostgreSQL, so the operator and the function cannot differ on a domain
   error, on overflow or on a special value. Its precedence is in the table at the top of this file. */
power_expr : condition TCARET condition { $$.n = NodeAst.FunctionCall("pow", $1.n, $3.n); }
           ;

/* The binary bitwise operators. `#` is XOR, as in PostgreSQL; `^` is power. */
bitwise_expr : condition TBITAND condition { $$.n = new(NodeType.ExprBitAnd, $1.n, $3.n, null, null, null, null, null, null); }
             | condition TBITOR condition { $$.n = new(NodeType.ExprBitOr, $1.n, $3.n, null, null, null, null, null, null); }
             | condition TBITXOR condition { $$.n = new(NodeType.ExprBitXor, $1.n, $3.n, null, null, null, null, null, null); }
             | condition TSHIFTLEFT condition { $$.n = new(NodeType.ExprShiftLeft, $1.n, $3.n, null, null, null, null, null, null); }
             | condition TSHIFTRIGHT condition { $$.n = new(NodeType.ExprShiftRight, $1.n, $3.n, null, null, null, null, null, null); }
             ;

/* Prefix `~` is bitwise NOT; binary `a ~ b` stays the regex match. The lexer gives both the one
   token TREGEXMATCH, and the position tells them apart: this rule applies only where an operand
   starts, and the regex rule only after an operand. It binds as tightly as unary minus, so `~a + 1`
   is `(~a) + 1`. PostgreSQL gives a prefix operator the "any other operator" level and reads that
   text as `~(a + 1)`; the tighter binding is the C and MySQL reading, and the one a reader expects. */
bit_not_expr : TREGEXMATCH condition %prec UMINUS { $$.n = new(NodeType.ExprBitNot, $2.n, null, null, null, null, null, null, null); }
             ;

/* `x::type` builds the very ExprCast node that CAST(x AS type) builds, so every consumer of a cast
   handles it with no change. It is left-associative, so x::text::int casts twice. */
postfix_cast_expr : condition TCOLONCOLON cast_target_type { $$.n = new(NodeType.ExprCast, $1.n, $3.n, null, null, null, null, null, null); }
                  ;

/* `x[i]` on an array value, 1-based. The operand is any condition, so a column, a call, a cast,
   a parenthesised ARRAY[...] or another subscript all work; the bracket delimits the index. */
subscript_expr : condition LBRACKET condition RBRACKET { $$.n = new(NodeType.ExprSubscript, $1.n, $3.n, null, null, null, null, null, null); }
               ;

/* `x LIKE p ESCAPE e` is `x LIKE like_escape(p, e)`, as in PostgreSQL. So the matcher knows one escape
   character, and no expression walk needs a third operand. */
like_expr : condition TLIKE condition { $$.n = new(NodeType.ExprLike, $1.n, $3.n, null, null, null, null, null, null); }
          | condition TLIKE condition TESCAPE condition %prec TLIKE { $$.n = new(NodeType.ExprLike, $1.n, NodeAst.FunctionCall("like_escape", $3.n, $5.n), null, null, null, null, null, null); }
          ;

ilike_expr : condition TILIKE condition { $$.n = new(NodeType.ExprILike, $1.n, $3.n, null, null, null, null, null, null); }
           | condition TILIKE condition TESCAPE condition %prec TILIKE { $$.n = new(NodeType.ExprILike, $1.n, NodeAst.FunctionCall("like_escape", $3.n, $5.n), null, null, null, null, null, null); }
           ;

/* `x NOT LIKE p` and `x NOT ILIKE p` are NOT over the positive node (NodeAst.Not). */
not_like_expr : condition TNOT TLIKE condition { $$.n = NodeAst.Not(new(NodeType.ExprLike, $1.n, $4.n, null, null, null, null, null, null)); }
              | condition TNOT TLIKE condition TESCAPE condition %prec TLIKE { $$.n = NodeAst.Not(new(NodeType.ExprLike, $1.n, NodeAst.FunctionCall("like_escape", $4.n, $6.n), null, null, null, null, null, null)); }
              ;

not_ilike_expr : condition TNOT TILIKE condition { $$.n = NodeAst.Not(new(NodeType.ExprILike, $1.n, $4.n, null, null, null, null, null, null)); }
               | condition TNOT TILIKE condition TESCAPE condition %prec TILIKE { $$.n = NodeAst.Not(new(NodeType.ExprILike, $1.n, NodeAst.FunctionCall("like_escape", $4.n, $6.n), null, null, null, null, null, null)); }
               ;

regex_match_expr      : condition TREGEXMATCH    condition { $$.n = new(NodeType.ExprRegexMatch,      $1.n, $3.n, null, null, null, null, null, null); } ;
regex_imatch_expr     : condition TREGEXIMATCH   condition { $$.n = new(NodeType.ExprRegexMatchCi,    $1.n, $3.n, null, null, null, null, null, null); } ;
regex_not_match_expr  : condition TREGEXNOTMATCH  condition { $$.n = new(NodeType.ExprRegexNotMatch,   $1.n, $3.n, null, null, null, null, null, null); } ;
regex_not_imatch_expr : condition TREGEXNOTIMATCH condition { $$.n = new(NodeType.ExprRegexNotMatchCi, $1.n, $3.n, null, null, null, null, null, null); } ;

is_null_expr : condition TIS TNULL { $$.n = new(NodeType.ExprIsNull, $1.n, NodeAst.Null, null, null, null, null, null, null); }
             ;

is_not_null_expr : condition TIS TNOT TNULL { $$.n = new(NodeType.ExprIsNotNull, $1.n, $3.n, null, null, null, null, null, null); }
                 ;

/* IS TRUE/FALSE are truth tests, not comparisons: a NULL operand yields FALSE, never unknown.
   The negated forms therefore match NULL as well, which is why they are distinct node types
   rather than sugar for `= TRUE` / `= FALSE`. */
is_true_expr : condition TIS TTRUE { $$.n = new(NodeType.ExprIsTrue, $1.n, null, null, null, null, null, null, null); }
             ;

is_not_true_expr : condition TIS TNOT TTRUE { $$.n = new(NodeType.ExprIsNotTrue, $1.n, null, null, null, null, null, null, null); }
                 ;

is_false_expr : condition TIS TFALSE { $$.n = new(NodeType.ExprIsFalse, $1.n, null, null, null, null, null, null, null); }
              ;

is_not_false_expr : condition TIS TNOT TFALSE { $$.n = new(NodeType.ExprIsNotFalse, $1.n, null, null, null, null, null, null, null); }
                  ;

/* `a IS DISTINCT FROM b` compares with NULL as a value, and never yields unknown. It binds as IS does,
   looser than `=` and tighter than NOT, as in PostgreSQL: `NOT a IS DISTINCT FROM b` is
   `NOT (a IS DISTINCT FROM b)`, and `a = b IS DISTINCT FROM c` is `(a = b) IS DISTINCT FROM c`. IS is
   non-associative, so `a IS DISTINCT FROM b IS NULL` is a syntax error; parentheses group it.
   `a IS NOT DISTINCT FROM b` is NOT over the positive node (NodeAst.Not), which is exact because the
   positive node is never NULL. */
is_distinct_from_expr : condition TIS TDISTINCT TFROM condition %prec TIS { $$.n = new(NodeType.ExprIsDistinctFrom, $1.n, $5.n, null, null, null, null, null, null); }
                      ;

is_not_distinct_from_expr : condition TIS TNOT TDISTINCT TFROM condition %prec TIS { $$.n = NodeAst.Not(new(NodeType.ExprIsDistinctFrom, $1.n, $6.n, null, null, null, null, null, null)); }
                          ;

in_subquery_expr : condition TIN query_expr { $$.n = new(NodeType.ExprInSubquery, $1.n, $3.n, null, null, null, null, null, null); }
                 | condition TIN LPAREN in_value_list RPAREN { $$.n = new(NodeType.ExprInMembership, $1.n, $4.n, null, null, null, null, null, null); }
                 ;

not_in_subquery_expr : condition TNOT TIN query_expr { $$.n = new(NodeType.ExprNotInSubquery, $1.n, $4.n, null, null, null, null, null, null); }
                     | condition TNOT TIN LPAREN in_value_list RPAREN { $$.n = new(NodeType.ExprNotInMembership, $1.n, $5.n, null, null, null, null, null, null); }
                     ;

in_value_list : in_value_list TCOMMA in_value_item { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
              | in_value_item { $$.n = $1.n; $$.s = $1.s; }
              ;

in_value_item : simple_expr { $$.n = $1.n; $$.s = $1.s; }
              ;

exists_subquery_expr : TEXISTS query_expr { $$.n = new(NodeType.ExprExistsSubquery, $2.n, null, null, null, null, null, null, null); }
                     ;

scalar_subquery_expr : query_expr { $$.n = new(NodeType.ExprScalarSubquery, $1.n, null, null, null, null, null, null, null); }
                     ;

/* A qualified call, extension.function(...), names the C# extension whose function it calls; the name
   node carries the dotted text, and the evaluator resolves it against the extensions installed in the
   statement's database.
   The fifth form, a call whose one argument is written as a bare subquery, exists for
   `x = ANY (SELECT ...)`: after `any(` an argument must be an expression, which a bare SELECT is not.
   Its argument is the same ExprScalarSubquery node that `any((SELECT ...))` builds, so the rewrite in
   NodeAst.Comparison sees one shape for both spellings. On any other function it is a call with a
   scalar-subquery argument, exactly as the doubly parenthesized form already was. */
fcall_expr : identifier LPAREN RPAREN { $$.n = new(NodeType.ExprFuncCall, $1.n, null, null, null, null, null, null, null); }
           | identifier LPAREN fcall_argument_list RPAREN { $$.n = new(NodeType.ExprFuncCall, $1.n, $3.n, null, null, null, null, null, null); }
           | qualified_identifier LPAREN RPAREN { $$.n = new(NodeType.ExprFuncCall, $1.n, null, null, null, null, null, null, null); }
           | qualified_identifier LPAREN fcall_argument_list RPAREN { $$.n = new(NodeType.ExprFuncCall, $1.n, $3.n, null, null, null, null, null, null); }
           | clock_word { $$.n = ClockCall.Build($1.s, null); }
           | clock_word LPAREN RPAREN { $$.n = ClockCall.Build($1.s, null); }
           | clock_word LPAREN fcall_argument_list RPAREN { $$.n = ClockCall.Build($1.s, $3.n); }
           | identifier query_expr { $$.n = new(NodeType.ExprFuncCall, $1.n, new NodeAst(NodeType.ExprScalarSubquery, $2.n, null, null, null, null, null, null, null), null, null, null, null, null, null); }
           ;

/* The clock functions that the SQL standard writes without parentheses. Both spellings, CURRENT_DATE and
   CURRENT_DATE(), build the same call node, so every later step reads one form. ClockCall refuses
   CURRENT_TIME and LOCALTIME, which need the TIME type, and the precision argument. */
clock_word : TCURRENT_DATE { $$.s = $1.s; }
           | TCURRENT_TIMESTAMP { $$.s = $1.s; }
           | TLOCALTIMESTAMP { $$.s = $1.s; }
           | TCURRENT_TIME { $$.s = $1.s; }
           | TLOCALTIME { $$.s = $1.s; }
           ;

/* A window function call: fn(args) OVER (PARTITION BY … ORDER BY … frame). Only `expr` admits it,
   not the narrower operand rules (between_bound, position_operand), so a window call in a BETWEEN
   bound is a syntax error. A column DEFAULT parses one and the executor refuses it. WindowAst checks
   every plain word and refuses the frame forms CamusDB does not run with a named InvalidInput error. `OVER name` names a
   window from a WINDOW clause, which is not supported; it is parsed only to refuse it by name. */
window_call_expr : fcall_expr TOVER LPAREN RPAREN { $$.n = WindowAst.Call($1.n, null); }
                 | fcall_expr TOVER LPAREN window_spec RPAREN { $$.n = WindowAst.Call($1.n, $4.n); }
                 | fcall_expr TOVER identifier { $$.n = WindowAst.RefuseNamedWindow($3.n); }
                 ;

/* Each clause is optional, but the alternatives list the combinations instead of using empty rules:
   PARTITION BY and a frame both start with a plain word, so an empty partition rule would have to be
   reduced before the parser can see which of the two it is reading. */
window_spec : window_partition { $$.n = WindowAst.Spec($1.n, null, null); }
            | window_partition window_order { $$.n = WindowAst.Spec($1.n, $2.n, null); }
            | window_partition window_order window_frame { $$.n = WindowAst.Spec($1.n, $2.n, $3.n); }
            | window_partition window_frame { $$.n = WindowAst.Spec($1.n, null, $2.n); }
            | window_order { $$.n = WindowAst.Spec(null, $1.n, null); }
            | window_order window_frame { $$.n = WindowAst.Spec(null, $1.n, $2.n); }
            | window_frame { $$.n = WindowAst.Spec(null, null, $1.n); }
            ;

window_partition : TIDENTIFIER TBY window_partition_list { $$.n = WindowAst.Partition($1.s, $3.n); }
                 ;

window_partition_list : window_partition_list TCOMMA expr { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
                      | expr { $$.n = $1.n; }
                      ;

window_order : TORDER TBY order_list { $$.n = $3.n; }
             ;

/* ROWS|RANGE|GROUPS <bound> or ROWS|RANGE|GROUPS BETWEEN <bound> AND <bound>, then an optional
   EXCLUDE clause. GROUPS and EXCLUDE are parsed so that WindowAst can refuse them by name. The
   EXCLUDE rule reads two words only: its action throws, so EXCLUDE NO OTHERS is refused before the
   third word is read, and a three-word alternative would only add a shift/reduce conflict. */
window_frame : TIDENTIFIER window_frame_bound { $$.n = WindowAst.Frame($1.s, $2.n, null); }
             | TIDENTIFIER TBETWEEN window_frame_bound TAND window_frame_bound { $$.n = WindowAst.Frame($1.s, $3.n, $5.n); }
             | window_frame TIDENTIFIER TIDENTIFIER { $$.n = WindowAst.RefuseExclude($2.s); }
             | window_frame TIDENTIFIER TGROUP { $$.n = WindowAst.RefuseExclude($2.s); }
             ;

window_frame_bound : TIDENTIFIER TIDENTIFIER { $$.n = WindowAst.Bound($1.s, $2.s); }
                   | int TIDENTIFIER { $$.n = WindowAst.OffsetBound($1.n, $2.s); }
                   | placeholder TIDENTIFIER { $$.n = WindowAst.OffsetBound($1.n, $2.s); }
                   | float TIDENTIFIER { $$.n = WindowAst.OffsetBound($1.n, $2.s); }
                   | string TIDENTIFIER { $$.n = WindowAst.OffsetBound($1.n, $2.s); }
                   ;

/* name(x FROM y) and name(FROM y): EXTRACT(field FROM x), EXTRACT('field' FROM x), TRIM('x' FROM s) and
   TRIM(FROM s). Neither EXTRACT nor TRIM is a keyword, so a table or column with either name keeps
   working; the FROM inside the parentheses is what tells this form apart from an ordinary call.
   FromArgumentCall checks the name: EXTRACT builds the call extract('field', x) and TRIM builds trim(s, 'x').
   The first operand is any expression, so TRIM takes a column or a parameter as its characters. */
from_argument_expr : identifier LPAREN condition TFROM condition RPAREN { $$.n = FromArgumentCall($1.n, $3.n, $5.n); }
                   | identifier LPAREN TFROM condition RPAREN { $$.n = FromArgumentCall($1.n, null, $4.n); }
                   ;

/* TRIM(BOTH 'x' FROM s), TRIM(LEADING FROM s) and the other SQL-standard forms that name a side. TTRIM_SPEC
   is the whole opening TRIM(BOTH, TRIM(LEADING or TRIM(TRAILING, and its value is the side. TrimCall builds
   the call trim, ltrim or rtrim, so TRIM(LEADING 'x' FROM s) is ltrim(s, 'x'). */
trim_expr : TTRIM_SPEC condition TFROM condition RPAREN { $$.n = TrimCall.Build($1.s, $2.n, $4.n); }
          | TTRIM_SPEC TFROM condition RPAREN { $$.n = TrimCall.Build($1.s, null, $3.n); }
          ;

/* POSITION(needle IN haystack). POSITION is matched as a plain identifier, not a keyword, for the same
   reason as EXTRACT; PositionCall checks the name and builds the call strpos(haystack, needle).
   The haystack is restricted to position_operand, which cannot start with a parenthesis: after IN a
   parenthesis already opens an IN list or a subquery, so a parenthesised haystack would be ambiguous.
   A needle can use any operator that binds tighter than IN, such as || or +. A needle that uses a comparison
   or AND must be parenthesised. strpos(haystack, needle) takes any expression in both places. */
position_expr : identifier LPAREN condition TIN position_operand RPAREN { $$.n = PositionCall.Build($1.n, $3.n, $5.n); }
              ;

position_operand : simple_expr { $$.n = $1.n; }
                 | fcall_expr { $$.n = $1.n; }
                 | cast_expr { $$.n = $1.n; }
                 | case_expr { $$.n = $1.n; }
                 ;

cast_expr : TCAST LPAREN condition TAS cast_target_type RPAREN { $$.n = new(NodeType.ExprCast, $3.n, $5.n, null, null, null, null, null, null); }
          ;

/* CASE is self-delimiting (TCASE … TEND), so it needs no precedence declaration and slots into the
 * expr alternatives beside cast_expr / fcall_expr. Two forms share the WHEN list and ELSE:
 *   searched — TCASE <when-list> [ELSE r] TEND      (leftAst = null)
 *   simple   — TCASE <op> <when-list> [ELSE r] TEND (leftAst = op, each WHEN compares op = value)
 * The parser tells them apart because a condition can never begin with TWHEN. */
case_expr : TCASE case_when_list case_else_opt TEND
              { $$.n = new(NodeType.ExprCase, null, $2.n, $3.n, null, null, null, null, null); }
          | TCASE condition case_when_list case_else_opt TEND
              { $$.n = new(NodeType.ExprCase, $2.n, $3.n, $4.n, null, null, null, null, null); }
          /* IF(cond, a, b) is the searched CASE WHEN cond THEN a ELSE b END, marked "IF" in yytext so
           * errors and rendering name IF. IF is a reserved word (IF EXISTS, IF NOT EXISTS), and no
           * expression starts with it, so this adds no conflict. */
          | TIF LPAREN condition TCOMMA condition TCOMMA condition RPAREN
              { $$.n = new(NodeType.ExprCase, null, new(NodeType.ExprCaseWhen, $3.n, $5.n, null, null, null, null, null, null), $7.n, null, null, null, null, "IF"); }
          ;

case_when_list : case_when_list case_when_clause
                   { $$.n = new(NodeType.ExprCaseWhenList, $1.n, $2.n, null, null, null, null, null, null); }
               | case_when_clause { $$.n = $1.n; $$.s = $1.s; }
               ;

case_when_clause : TWHEN condition TTHEN condition
                     { $$.n = new(NodeType.ExprCaseWhen, $2.n, $4.n, null, null, null, null, null, null); }
                 ;

case_else_opt : TELSE condition { $$.n = $2.n; }
              | { $$.n = null; }
              ;

fcall_argument_list  : fcall_argument_list TCOMMA fcall_argument_item { $$.n = new(NodeType.ExprArgumentList, $1.n, $3.n, null, null, null, null, null, null); }
                     | fcall_argument_item { $$.n = $1.n; $$.s = $1.s; }
                     ;

fcall_argument_item : expr { $$.n = $1.n; $$.s = $1.s; }
                    ;

group_paren_expr : LPAREN condition RPAREN { $$.n = $2.n; $$.s = $2.s; }
                 ;

simple_expr : any_identifier { $$.n = $1.n; $$.s = $1.s; }
            /* KEY is reserved (PRIMARY KEY, FOREIGN KEY, FOR NO KEY UPDATE), but jsonb_each names its
               first column "key", as in PostgreSQL. So inside an expression, and after a dot, the word
               is a column reference. It stays reserved where a name is declared, which keeps the
               grammar free of conflicts. */
            | TKEY { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, "key"); }
			| int { $$.n = $1.n; $$.s = $1.s; }
            | bytes { $$.n = $1.n; $$.s = $1.s; }
            | array_literal { $$.n = $1.n; $$.s = $1.s; }
            | float { $$.n = $1.n; $$.s = $1.s; }
            | string { $$.n = $1.n; $$.s = $1.s; }
            | bool { $$.n = $1.n; $$.s = $1.s; }
            | null { $$.n = $1.n; $$.s = $1.s; }
            | placeholder { $$.n = $1.n; $$.s = $1.s; }
            | numeric_literal { $$.n = $1.n; $$.s = $1.s; }
            | temporal_literal { $$.n = $1.n; $$.s = $1.s; }
            | identifier_typed_literal { $$.n = $1.n; $$.s = $1.s; }
            | interval_literal { $$.n = $1.n; $$.s = $1.s; }
			;

/* JSONB '{"a": 1}' (also JSON '…'): the PostgreSQL typed literal for a type whose name is a plain
   identifier. It builds the same ExprCast node as '…'::jsonb, so the text is parsed by the cast. */
identifier_typed_literal : TIDENTIFIER string { $$.n = IdentifierTypedLiteral($1.s, $2.n); }
                         ;

/* INTERVAL '1 day 2 hours' (PostgreSQL), INTERVAL '3' HOUR (SQL standard) and INTERVAL 3 HOUR (MySQL).
   The lexer returns TINTERVAL only when a quote, a digit or a parameter follows the word, so a column
   named interval stays an identifier. Every form builds nodes that exist already: a cast of the text to
   the interval type, or n * CAST('1 hour' AS interval). An identifier right after INTERVAL '…' is read
   as its unit (see INTERVAL_TEXT in the precedence list). */
interval_literal : TINTERVAL string %prec INTERVAL_TEXT { $$.n = new(NodeType.ExprCast, $2.n, IntervalTypeNode(), null, null, null, null, null, null); }
                 | TINTERVAL string TIDENTIFIER { $$.n = IntervalWithUnit($2.n, $3.s); }
                 | TINTERVAL int TIDENTIFIER { $$.n = IntervalWithUnit($2.n, $3.s); }
                 | TINTERVAL float TIDENTIFIER { $$.n = IntervalWithUnit($2.n, $3.s); }
                 | TINTERVAL placeholder TIDENTIFIER { $$.n = IntervalWithUnit($2.n, $3.s); }
                 ;

/* NUMERIC '1.23' is the Spanner typed literal. It builds the ExprCast node that CAST('1.23' AS NUMERIC)
   builds, so the string is parsed exactly by the cast and never passes through a float. */
numeric_literal : TTYPE_NUMERIC string { $$.n = new(NodeType.ExprCast, $2.n, NodeAst.TypeNumeric, null, null, null, null, null, null); }
                ;

/* DATE '2018-03-01' and TIMESTAMP '2018-03-01T10:00:00Z' (also DATETIME '…') are the SQL standard typed
   literals. Each builds the ExprCast node that CAST('…' AS DATE) or CAST('…' AS DATETIME) builds, so the
   cast parses the text and refuses a malformed value with the same error. */
temporal_literal : TTYPE_DATE string { $$.n = new(NodeType.ExprCast, $2.n, NodeAst.TypeDate, null, null, null, null, null, null); }
                 | TTYPE_DATETIME string { $$.n = new(NodeType.ExprCast, $2.n, NodeAst.TypeDateTime, null, null, null, null, null, null); }
                 ;

use_default_expr : TDEFAULT { $$.n = NodeAst.ExprDefault; }
                 ;

projection_all : TMULT { $$.n = NodeAst.ExprAllFields; }
               ;

any_identifier : qualified_identifier { $$.n = $1.n; $$.s = $1.s; }
               | identifier { $$.n = $1.n; $$.s = $1.s; }
               | escaped_identifier { $$.n = $1.n; $$.s = $1.s; }
               ;

qualified_identifier : any_identifier TDOT any_identifier
                     { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, string.Concat($1.n.yytext, ".", $3.n.yytext)); }
                     | any_identifier TDOT TKEY
                     { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, string.Concat($1.n.yytext, ".key")); }
                     /* After a dot a clock word is a column name, as in PostgreSQL: t.current_date. */
                     | any_identifier TDOT clock_word
                     { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, string.Concat($1.n.yytext, ".", $3.s)); }
                     ;
           
identifier  : TIDENTIFIER { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, $$.s); }
            | TESCAPE { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, $1.s); }
            ;

escaped_identifier  : TESCAPED_IDENTIFIER { $$.n = new(NodeType.Identifier, null, null, null, null, null, null, null, $$.s.Trim('`')); }
                    ;

int     : TDIGIT { $$.n = new(NodeType.Integer, null, null, null, null, null, null, null, $$.s); }
        ;

float    : TFLOAT { $$.n = new(NodeType.Float, null, null, null, null, null, null, null, $$.s); }
         ;

string  : TSTRING { $$.n = new(NodeType.String, null, null, null, null, null, null, null, $$.s); }
        ;

bytes   : TBYTESLIT { $$.n = new(NodeType.BytesLiteral, null, null, null, null, null, null, null, $$.s); }
        ;

array_literal : TTYPE_ARRAY LBRACKET RBRACKET { $$.n = new(NodeType.ArrayLiteral, null, null, null, null, null, null, null, null); }
              | TTYPE_ARRAY LBRACKET array_element_list RBRACKET { $$.n = new(NodeType.ArrayLiteral, $3.n, null, null, null, null, null, null, null); }
              ;

/* Each element is a full expression, as in PostgreSQL: ARRAY[n::text, upper(s), a + 1]. The brackets
   and commas delimit every element, the same way they delimit a function's arguments. */
array_element_list : array_element_list TCOMMA expr { $$.n = new(NodeType.ExprList, $1.n, $3.n, null, null, null, null, null, null); }
                   | expr { $$.n = $1.n; $$.s = $1.s; }
                   ;

bool    : TTRUE { $$.n = NodeAst.True; }
        | TFALSE { $$.n = NodeAst.False; }
        ;

null    : TNULL { $$.n = NodeAst.Null; }
        ;

placeholder : TPLACEHOLDER { $$.n = new(NodeType.Placeholder, null, null, null, null, null, null, null, $$.s); }
            ;

%%
