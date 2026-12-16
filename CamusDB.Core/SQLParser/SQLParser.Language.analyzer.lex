%namespace CamusDB.Core.SQLParser
%scannertype sqlScanner
%visibility internal
%tokentype Token

%option stack, minimize, parser, verbose, persistbuffer, noembedbuffers, unicode

%x BLOCKCOMMENT
%x DOLLARQUOTE

TDatabases      (D|d)(A|a)(T|t)(A|a)(B|b)(A|a)(S|s)(E|e)(S|s)
TDatabase       (D|d)(A|a)(T|t)(A|a)(B|b)(A|a)(S|s)(E|e)
TSelect         (S|s)(E|e)(L|l)(E|e)(C|c)(T|t)
TFrom           (F|f)(R|r)(O|o)(M|m)
TWhere          (W|w)(H|h)(E|e)(R|r)(E|e)
TOrder          (O|o)(R|r)(D|d)(E|e)(R|r)
TBy             (B|b)(Y|y)
TBetween         (B|b)(E|e)(T|t)(W|w)(E|e)(E|e)(N|n)
TAnd            (A|a)(N|n)(D|d)
TOr             (O|o)(R|r)
TOn             (O|o)(N|n)
TIn             (I|i)(N|n)
TIs             (I|i)(S|s)
TAsc            (A|a)(S|s)(C|c)
TLike           (L|l)(I|i)(K|k)(E|e)
TILike          (I|i)(L|l)(I|i)(K|k)(E|e)
TRegexIMatch    ~\*
TRegexMatch     ~
TRegexNotIMatch !~\*
TRegexNotMatch  !~
TTrue           (T|t)(R|r)(U|u)(E|e)
TFalse          (F|f)(A|a)(L|l)(S|s)(E|e)
TUpdate         (U|u)(P|p)(D|d)(A|a)(T|t)(E|e)
TSet            (S|s)(E|e)(T|t)
TDelete 	    (D|d)(E|e)(L|l)(E|e)(T|t)(E|e)
TInsert 	    (I|i)(N|n)(S|s)(E|e)(R|r)(T|t)
TInto 		    (I|i)(N|n)(T|t)(O|o)
TValues         (V|v)(A|a)(L|l)(U|u)(E|e)(S|s)
TCreate         (C|c)(R|r)(E|e)(A|a)(T|t)(E|e)
TTable          (T|t)(A|a)(B|b)(L|l)(E|e)
TIf 		    (I|i)(F|f)
TExists 	    (E|e)(X|x)(I|i)(S|s)(T|t)(S|s)
TNot            (N|n)(O|o)(T|t)
TNull           (N|n)(U|u)(L|l)(L|l)
TPrimary 	    (P|p)(R|r)(I|i)(M|m)(A|a)(R|r)(Y|y)
TKey 		    (K|k)(E|e)(Y|y)
TUnique 	    (U|u)(N|n)(I|i)(Q|q)(U|u)(E|e)
TIndex 		    (I|i)(N|n)(D|d)(E|e)(X|x)
TIndexes 		(I|i)(N|n)(D|d)(E|e)(X|x)(E|e)(S|s)
TWithout        (W|w)(I|i)(T|t)(H|h)(O|o)(U|u)(T|t)
TDefault 		(D|d)(E|e)(F|f)(A|a)(U|u)(L|l)(T|t)
TAlter 		    (A|a)(L|l)(T|t)(E|e)(R|r)
TWAdd 		    (A|a)(D|d)(D|d)
TDrop 		    (D|d)(R|r)(O|o)(P|p)
TForce 		    (F|f)(O|o)(R|r)(C|c)(E|e)
TRelink 		(R|r)(E|e)(L|l)(I|i)(N|n)(K|k)
TOrphan 		(O|o)(R|r)(P|p)(H|h)(A|a)(N|n)
TTruncate 		(T|t)(R|r)(U|u)(N|n)(C|c)(A|a)(T|t)(E|e)
TColumn 	    (C|c)(O|o)(L|l)(U|u)(M|m)(N|n)
TLimit          (L|l)(I|i)(M|m)(I|i)(T|t)
TOffset         (O|o)(F|f)(F|f)(S|s)(E|e)(T|t)
TAs 		    (A|a)(S|s)
TAsOfSystemTime (A|a)(S|s)[ \t\r\n]+(O|o)(F|f)[ \t\r\n]+(S|s)(Y|y)(S|s)(T|t)(E|e)(M|m)[ \t\r\n]+(T|t)(I|i)(M|m)(E|e)
TGroup 		    (G|g)(R|r)(O|o)(U|u)(P|p)
THaving         (H|h)(A|a)(V|v)(I|i)(N|n)(G|g)
TDistinct       (D|d)(I|i)(S|s)(T|t)(I|i)(N|n)(C|c)(T|t)
TUnion          (U|u)(N|n)(I|i)(O|o)(N|n)
TIntersect      (I|i)(N|n)(T|t)(E|e)(R|r)(S|s)(E|e)(C|c)(T|t)
TExcept         (E|e)(X|x)(C|c)(E|e)(P|p)(T|t)
TJoin           (J|j)(O|o)(I|i)(N|n)
TInner          (I|i)(N|n)(N|n)(E|e)(R|r)
TLeft           (L|l)(E|e)(F|f)(T|t)
TRight          (R|r)(I|i)(G|g)(H|h)(T|t)
TOuter          (O|o)(U|u)(T|t)(E|e)(R|r)
TCross          (C|c)(R|r)(O|o)(S|s)(S|s)
TShow 		    (S|s)(H|h)(O|o)(W|w)
TColumns 	    (C|c)(O|o)(L|l)(U|u)(M|m)(N|n)(S|s)
TTables         (T|t)(A|a)(B|b)(L|l)(E|e)(S|s)
TDesc           (D|d)(E|e)(S|s)(C|c)
TDescribe       (D|d)(E|e)(S|s)(C|c)(R|r)(I|i)(B|b)(E|e)
TTypeString     (S|s)(T|t)(R|r)(I|i)(N|n)(G|g)
TTypeChar       (C|c)(H|h)(A|a)(R|r)
TTypeVarchar    (V|v)(A|a)(R|r)(C|c)(H|h)(A|a)(R|r)
TTypeText       (T|t)(E|e)(X|x)(T|t)
TTypeInt64      (I|i)(N|n)(T|t)(6)(4)
TTypeSmallInt   (S|s)(M|m)(A|a)(L|l)(L|l)(I|i)(N|n)(T|t)
TTypeInt        (I|i)(N|n)(T|t)
TTypeFloat64    (F|f)(L|l)(O|o)(A|a)(T|t)(6)(4)
TTypeFloat32    (F|f)(L|l)(O|o)(A|a)(T|t)(3)(2)
TTypeFloat      (F|f)(L|l)(O|o)(A|a)(T|t)
TTypeReal       (R|r)(E|e)(A|a)(L|l)
TTypeObjectId   (O|o)(B|b)(J|j)(E|e)(C|c)(T|t)(_)(I|i)(D|d)
TTypeSObjectId  (O|o)(I|i)(D|d)
TTypeBool       (B|b)(O|o)(O|o)(L|l)
TTypeBoolean    (B|b)(O|o)(O|o)(L|l)(E|e)(A|a)(N|n)
TTypeBytes      (B|b)(Y|y)(T|t)(E|e)(S|s)
TTypeBlob       (B|b)(L|l)(O|o)(B|b)
TTypeDatetime   (D|d)(A|a)(T|t)(E|e)(T|t)(I|i)(M|m)(E|e)
TTypeTimestamp  (T|t)(I|i)(M|m)(E|e)(S|s)(T|t)(A|a)(M|m)(P|p)
TTypeDate       (D|d)(A|a)(T|t)(E|e)
TTypeUuid       (U|u)(U|u)(I|i)(D|d)
TTypeGuid       (G|g)(U|u)(I|i)(D|d)
TTypeNumeric    (N|n)(U|u)(M|m)(E|e)(R|r)(I|i)(C|c)
TTypeDecimal    (D|d)(E|e)(C|c)(I|i)(M|m)(A|a)(L|l)
TTypeArray      (A|a)(R|r)(R|r)(A|a)(Y|y)
TInterval       (I|i)(N|n)(T|t)(E|e)(R|r)(V|v)(A|a)(L|l)
TTrim           (T|t)(R|r)(I|i)(M|m)
TTrimSide       (B|b)(O|o)(T|t)(H|h)|(L|l)(E|e)(A|a)(D|d)(I|i)(N|n)(G|g)|(T|t)(R|r)(A|a)(I|i)(L|l)(I|i)(N|n)(G|g)
TCast           (C|c)(A|a)(S|s)(T|t)
TCase           (C|c)(A|a)(S|s)(E|e)
TWhen           (W|w)(H|h)(E|e)(N|n)
TThen           (T|t)(H|h)(E|e)(N|n)
TElse           (E|e)(L|l)(S|s)(E|e)
TEnd            (E|e)(N|n)(D|d)
TInteger        (I|i)(N|n)(T|t)(E|e)(G|g)(E|e)(R|r)
TInclude        (I|i)(N|n)(C|c)(L|l)(U|u)(D|d)(E|e)
TDouble         (D|d)(O|o)(U|u)(B|b)(L|l)(E|e)
TDoublePrecision (D|d)(O|o)(U|u)(B|b)(L|l)(E|e)[ \t\r\n]+(P|p)(R|r)(E|e)(C|c)(I|i)(S|s)(I|i)(O|o)(N|n)
TConstraint     (C|c)(O|o)(N|n)(S|s)(T|t)(R|r)(A|a)(I|i)(N|n)(T|t)
TCheck          (C|c)(H|h)(E|e)(C|c)(K|k)
TReferences     (R|r)(E|e)(F|f)(E|e)(R|r)(E|e)(N|n)(C|c)(E|e)(S|s)
TForeign        (F|f)(O|o)(R|r)(E|e)(I|i)(G|g)(N|n)
TDeferrable     (D|d)(E|e)(F|f)(E|e)(R|r)(R|r)(A|a)(B|b)(L|l)(E|e)
TInitially      (I|i)(N|n)(I|i)(T|t)(I|i)(A|a)(L|l)(L|l)(Y|y)
TNoAction       (N|n)(O|o)[ \t\r\n]+(A|a)(C|c)(T|t)(I|i)(O|o)(N|n)
TReturning      (R|r)(E|e)(T|t)(U|u)(R|r)(N|n)(I|i)(N|n)(G|g)
TUsing          (U|u)(S|s)(I|i)(N|n)(G|g)
TLateral        (L|l)(A|a)(T|t)(E|e)(R|r)(A|a)(L|l)
TCurrentDate      (C|c)(U|u)(R|r)(R|r)(E|e)(N|n)(T|t)_(D|d)(A|a)(T|t)(E|e)
TCurrentTimestamp (C|c)(U|u)(R|r)(R|r)(E|e)(N|n)(T|t)_(T|t)(I|i)(M|m)(E|e)(S|s)(T|t)(A|a)(M|m)(P|p)
TLocalTimestamp   (L|l)(O|o)(C|c)(A|a)(L|l)(T|t)(I|i)(M|m)(E|e)(S|s)(T|t)(A|a)(M|m)(P|p)
TCurrentTime      (C|c)(U|u)(R|r)(R|r)(E|e)(N|n)(T|t)_(T|t)(I|i)(M|m)(E|e)
TLocalTime        (L|l)(O|o)(C|c)(A|a)(L|l)(T|t)(I|i)(M|m)(E|e)
TExplain        (E|e)(X|x)(P|p)(L|l)(A|a)(I|i)(N|n)
TBegin          (B|b)(E|e)(G|g)(I|i)(N|n)
TStart          (S|s)(T|t)(A|a)(R|r)(T|t)
TCommit         (C|c)(O|o)(M|m)(M|m)(I|i)(T|t)
TComment        (C|c)(O|o)(M|m)(M|m)(E|e)(N|n)(T|t)
TRollback       (R|r)(O|o)(L|l)(L|l)(B|b)(A|a)(C|c)(K|k)
TRename         (R|r)(E|e)(N|n)(A|a)(M|m)(E|e)
TReset          (R|r)(E|e)(S|s)(E|e)(T|t)
TTo             (T|t)(O|o)
TAnalyze        (A|a)(N|n)(A|a)(L|l)(Y|y)(Z|z)(E|e)
TBranch         (B|b)(R|r)(A|a)(N|n)(C|c)(H|h)
TBranches       (B|b)(R|r)(A|a)(N|n)(C|c)(H|h)(E|e)(S|s)
TAncestors      (A|a)(N|n)(C|c)(E|e)(S|s)(T|t)(O|o)(R|r)(S|s)
TTransaction    (T|t)(R|r)(A|a)(N|n)(S|s)(A|a)(C|c)(T|t)(I|i)(O|o)(N|n)
TEvict          (E|e)(V|v)(I|i)(C|c)(T|t)
LParen          \(
RParen          \)
LBracket        \[
RBracket        \]
LBrace          \{
RBrace          \}
Eol             (\r\n?|\n)
NotWh           [^ \t\r\n]
Space           [ \t\r\n\f\v]
/* A digit run may carry single underscores between digits for grouping, as in 200_000 or
   1_000.000_5. The underscores are stripped before the text reaches the parser (see StripDigitSeparators).
   Hex integers keep the plain form. */
Digits          [0-9]+(_[0-9]+)*
Number          ("-"?{Digits})|("-"?[0][x][0-9A-Fa-f]+)
Exponent        (e|E)("+"|"-")?({Digits})
Decimal         (("-"?)({Digits})(\.)({Digits}){Exponent}?)|(("-"?)({Digits}){Exponent})
/* A number with a misplaced underscore: trailing (200_), doubled (2__0), or before a point or an
   exponent (1_.5, 1_e5). It is never longer than a valid literal only when the text is valid, and
   a tie goes to the earlier {Number}/{Decimal} rule, so valid literals never reach it. Without it,
   200_ would lex as the number 200 followed by the identifier _. */
BadNumber       ("-"?)[0-9][0-9_.]*_[a-zA-Z0-9_]*
StrChs          [^\\\"\a\b\f\n\r\t\v\0]
StrChs2          [^\\\'\a\b\f\n\r\t\v\0]
DotChr          [^\r\n]
LineComment     --{DotChr}*
EscChr          \\{DotChr}
OctDig          [0-7]
HexDig          [0-9a-fA-F]
OctEsc          \\{OctDig}{3}
HexEsc          \\x{HexDig}{2}
UniEsc          \\u{HexDig}{4}
UNIESC          \\U{HexDig}{8}
RawChs          [^\"\a\b\f\n\r\t\v\0]
RawChs2         [^\'\a\b\f\n\r\t\v\0]
String          \"({RawChs}|\"\")*\"
StringSingle    \'({RawChs2}|\'\')*\'
EscString       (E|e)\"({StrChs}|{EscChr}|{OctEsc}|{HexEsc}|{UniEsc}|{UNIESC}|\"\")*\"
EscStringSingle (E|e)\'({StrChs2}|{EscChr}|{OctEsc}|{HexEsc}|{UniEsc}|{UNIESC}|\'\')*\'
BytesLiteral    (X|x)\'{HexDig}*\'
Identifier      [a-zA-Z_][a-zA-Z0-9_]*
/* The quote of a dollar-quoted text: $$ or $tag$. The text between two equal quotes is raw: no
   escape, and it may hold quotes, semicolons, comments and line breaks. */
DollarQuote     \$([a-zA-Z_][a-zA-Z0-9_]*)?\$
EscIdentifier   (`)[a-zA-Z_][a-zA-Z0-9_]*(`)
/* A text between two backticks on one line that is not a valid name. A valid name matches both rules
   with the same length, and the tie goes to the earlier {EscIdentifier} rule. A backtick that does
   not close, or a text with a raw control character, matches neither and stays with the last rule. */
BadEscIdentifier (`)[^`\a\b\f\n\r\t\v\0]*(`)
Placeholder     (@)([a-zA-Z0-9_]+)
IndexNamePart   (~)?{Identifier}
QualifiedIndex  {Identifier}@{IndexNamePart}
TAt             @
TAdd            \+
TMult           \*
TMinus          \-
TDiv            /
TMod            %
TColonColon     ::
TConcat         \|\|
TBitOr          \|
TBitAnd         &
TBitXor         #
TCaret          \^
TShiftLeft      <<
TShiftRight     >>
TJsonFieldText  \-\>\>
TJsonField      \-\>
TJsonPathText   #\>\>
TJsonPath       #\>
TJsonDeletePath #\-
TJsonContains   @\>
TJsonExistsAny  \?\|
TJsonExistsAll  \?&
TJsonExists     \?
TComma          ,
TEquals         =
TNotEquals      <>
TNotEquals2     !=
TLess           <
TGreater        >
TLessEquals     <=
TGreaterEquals  >=
TDot            \.
TUser           (U|u)(S|s)(E|e)(R|r)
TIdentified     (I|i)(D|d)(E|e)(N|n)(T|t)(I|i)(F|f)(I|i)(E|e)(D|d)
TWith           (W|w)(I|i)(T|t)(H|h)
TGrants         (G|g)(R|r)(A|a)(N|n)(T|t)(S|s)
TGrant          (G|g)(R|r)(A|a)(N|n)(T|t)
TRevoke         (R|r)(E|e)(V|v)(O|o)(K|k)(E|e)
TPrivileges     (P|p)(R|r)(I|i)(V|v)(I|i)(L|l)(E|e)(G|g)(E|e)(S|s)
TFor            (F|f)(O|o)(R|r)
TOver           (O|o)(V|v)(E|e)(R|r)
TEscape         (E|e)(S|s)(C|c)(A|a)(P|p)(E|e)
TViews          (V|v)(I|i)(E|e)(W|w)(S|s)
TView           (V|v)(I|i)(E|e)(W|w)
TMaterialized   (M|m)(A|a)(T|t)(E|e)(R|r)(I|i)(A|a)(L|l)(I|i)(Z|z)(E|e)(D|d)
TRefresh        (R|r)(E|e)(F|f)(R|r)(E|e)(S|s)(H|h)
TSequences      (S|s)(E|e)(Q|q)(U|u)(E|e)(N|n)(C|c)(E|e)(S|s)
TSequence       (S|s)(E|e)(Q|q)(U|u)(E|e)(N|n)(C|c)(E|e)

%{

%}

%%

/* Scanner body */

{Number}		{ yylval.s = StripDigitSeparators(yytext); return (int)Token.TDIGIT; }

{Decimal}		{ yylval.s = StripDigitSeparators(yytext); return (int)Token.TFLOAT; }

{BadNumber}		{ throw InvalidNumericLiteral(yytext); }

{BytesLiteral}	{ yylval.s = yytext; return (int)Token.TBYTESLIT; }

{EscString}		{ yylval.s = yytext; return (int)Token.TSTRING; }

{EscStringSingle}  { yylval.s = yytext; return (int)Token.TSTRING; }

{String}		{ yylval.s = yytext; return (int)Token.TSTRING; }

{StringSingle}  { yylval.s = yytext; return (int)Token.TSTRING; }

{Space}+		/* skip */

{LParen} { return (int)Token.LPAREN; }

{RParen} { return (int)Token.RPAREN; }

{LBracket} { return (int)Token.LBRACKET; }

{RBracket} { return (int)Token.RBRACKET; }

{LBrace} { return (int)Token.LBRACE; }

{RBrace} { return (int)Token.RBRACE; }

{TLike} { return (int)Token.TLIKE; }

{TILike} { return (int)Token.TILIKE; }

{TRegexIMatch}    { return (int)Token.TREGEXIMATCH; }
{TRegexMatch}     { return (int)Token.TREGEXMATCH; }
{TRegexNotIMatch} { return (int)Token.TREGEXNOTIMATCH; }
{TRegexNotMatch}  { return (int)Token.TREGEXNOTMATCH; }

{TBegin} { return (int)Token.TBEGIN; }

{TRollback} { return (int)Token.TROLLBACK; }
{TRename} { return (int)Token.TRENAME; }
{TReset} { return (int)Token.TRESET; }
{TTo} { return (int)Token.TTO; }
{TAnalyze} { return (int)Token.TANALYZE; }
{TBranches} { return (int)Token.TBRANCHES; }
{TAncestors} { return (int)Token.TANCESTORS; }
{TBranch} { return (int)Token.TBRANCH; }
{TEvict} { return (int)Token.TEVICT; }

{TCommit} { return (int)Token.TCOMMIT; }

{TComment} { return (int)Token.TCOMMENT; }

{TStart} { return (int)Token.TSTART; }

{TTransaction} { return (int)Token.TTRANSACTION; }

{TDatabases} { return (int)Token.TDATABASES; }
{TDatabase} { return (int)Token.TDATABASE; }

{TSelect} { return (int)Token.TSELECT; }

{TFrom} { return (int)Token.TFROM; }

{TWhere} { return (int)Token.TWHERE; }

{TOrder} { return (int)Token.TORDER; }

{TBy} { return (int)Token.TBY; }

{TAsc} { return (int)Token.TASC; }

{TDesc} { return (int)Token.TDESC; }

{TTrue} { return (int)Token.TTRUE; }

{TFalse} { return (int)Token.TFALSE; }

{TUpdate} { return (int)Token.TUPDATE; }

{TDelete} { return (int)Token.TDELETE; }

{TSet} { return (int)Token.TSET; }

{TInsert} { return (int)Token.TINSERT; }

{TInto} { return (int)Token.TINTO; }

{TValues} { return (int)Token.TVALUES; }

{TCreate} { return (int)Token.TCREATE; }

{TIs} { return (int)Token.TIS; }

{TIf} { return (int)Token.TIF; }

{TExists} { return (int)Token.TEXISTS; }

{TTable} { return (int)Token.TTABLE; }

{TNot} { return (int)Token.TNOT; }

{TNull} { return (int)Token.TNULL; }

{TPrimary} { return (int)Token.TPRIMARY; }

{TKey} { return (int)Token.TKEY; }

{TDefault} { return (int)Token.TDEFAULT; }

{TUnique} { return (int)Token.TUNIQUE; }

{TIndex} { return (int)Token.TINDEX; }

{TIndexes} { return (int)Token.TINDEXES; }

{TWithout} { return (int)Token.TWITHOUT; }

{TInclude} { return (int)Token.TINCLUDE; }

{TAlter} { return (int)Token.TALTER; }

{TWAdd} { return (int)Token.TWADD; }

{TDrop} { return (int)Token.TDROP; }
{TForce} { return (int)Token.TFORCE; }
{TRelink} { return (int)Token.TRELINK; }
{TOrphan} { return (int)Token.TORPHAN; }
{TTruncate} { return (int)Token.TTRUNCATE; }

{TColumn} { return (int)Token.TCOLUMN; }

{TLimit} { return (int)Token.TLIMIT; }

{TOffset} { return (int)Token.TOFFSET; }

{TAsOfSystemTime} { return (int)Token.TASOFSYSTEMTIME; }

{TAs} { return (int)Token.TAS; }

{TGroup} { return (int)Token.TGROUP; }
{THaving} { return (int)Token.THAVING; }

{TDistinct} { return (int)Token.TDISTINCT; }

{TUnion} { return (int)Token.TUNION; }
{TIntersect} { return (int)Token.TINTERSECT; }
{TExcept} { return (int)Token.TEXCEPT; }

{TExplain} { return (int)Token.TEXPLAIN; }

{TJoin} { return (int)Token.TJOIN; }

{TInner} { return (int)Token.TINNER; }

{TLeft} { return (int)Token.TLEFT; }

{TRight} { return (int)Token.TRIGHT; }

{TOuter} { return (int)Token.TOUTER; }

{TCross} { return (int)Token.TCROSS; }

{TShow} { return (int)Token.TSHOW; }

{TColumns} { return (int)Token.TCOLUMNS; }

{TTables} { return (int)Token.TTABLES; }

{TDescribe} { return (int)Token.TDESCRIBE; }

{TTypeObjectId} { return (int)Token.TTYPE_OBJECT_ID; }

{TTypeSObjectId} { return (int)Token.TTYPE_OBJECT_ID; }

{TTypeVarchar} { return (int)Token.TTYPE_STRING; }

{TTypeChar} { return (int)Token.TTYPE_STRING; }

{TTypeText} { return (int)Token.TTYPE_STRING; }

{TTypeString} { return (int)Token.TTYPE_STRING; }

{TTypeInt64} { return (int)Token.TTYPE_INT64; }

{TTypeInt} { return (int)Token.TTYPE_INT32; }

{TTypeSmallInt} { return (int)Token.TTYPE_INT16; }

{TTypeFloat64} { return (int)Token.TTYPE_FLOAT64; }

{TTypeFloat32} { return (int)Token.TTYPE_FLOAT32; }

{TTypeFloat} { return (int)Token.TTYPE_FLOAT64; }

{TTypeReal} { return (int)Token.TTYPE_FLOAT32; }

{TTypeBool} { return (int)Token.TTYPE_BOOL; }

{TTypeBoolean} { return (int)Token.TTYPE_BOOL; }

{TTypeBytes} { return (int)Token.TTYPE_BYTES; }

{TTypeBlob} { return (int)Token.TTYPE_BYTES; }

{TTypeDatetime} { return (int)Token.TTYPE_DATETIME; }

{TTypeTimestamp} { return (int)Token.TTYPE_DATETIME; }

{TTypeDate} { return (int)Token.TTYPE_DATE; }

{TTypeUuid} { return (int)Token.TTYPE_UUID; }

{TTypeGuid} { return (int)Token.TTYPE_UUID; }

{TTypeNumeric} { return (int)Token.TTYPE_NUMERIC; }

{TTypeDecimal} { return (int)Token.TTYPE_NUMERIC; }

{TTypeArray} { return (int)Token.TTYPE_ARRAY; }

/* INTERVAL is a keyword only before its literal: a quote, a digit or a parameter. Anywhere else the word is
   an identifier, so a column named interval keeps working, as in PostgreSQL. The trailing context makes
   this rule longer than {Identifier}, so it wins. */
{TInterval}/[ \t\r\n]*['0-9@] { return (int)Token.TINTERVAL; }

/* TRIM(BOTH, TRIM(LEADING and TRIM(TRAILING open the SQL-standard form TRIM(BOTH 'x' FROM s), as one token.
   The three words are not reserved: they are read as the side only right after TRIM( and only when a value
   or FROM follows, so trim(leading) on a column named leading keeps working. The rule also matches the
   first character of what follows, to know that the word ends there; ReadTrimSide gives that character back. */
{TTrim}[ \t\r\n]*\([ \t\r\n]*({TTrimSide})([ \t\r\n]*['\"@(]|[ \t\r\n]+[a-zA-Z_0-9`]) { return ReadTrimSide(); }

{TCast} { return (int)Token.TCAST; }

{TCase} { return (int)Token.TCASE; }

{TWhen} { return (int)Token.TWHEN; }

{TThen} { return (int)Token.TTHEN; }

{TElse} { return (int)Token.TELSE; }

{TEnd} { return (int)Token.TEND; }

{TInteger} { return (int)Token.TINTEGER; }

/* One token, so PRECISION stays a plain identifier and stays usable as a table or column name. The
   longest match gives this rule the two words, and a DOUBLE alone stays TDOUBLE. */
{TDoublePrecision} { return (int)Token.TTYPE_FLOAT64; }

{TDouble} { return (int)Token.TDOUBLE; }

{TConstraint} { return (int)Token.TCONSTRAINT; }

{TCheck} { return (int)Token.TCHECK; }

{TReferences} { return (int)Token.TREFERENCES; }

{TForeign} { return (int)Token.TFOREIGN; }

{TDeferrable} { return (int)Token.TDEFERRABLE; }

{TInitially} { return (int)Token.TINITIALLY; }

{TNoAction} { return (int)Token.TNOACTION; }

{TReturning} { return (int)Token.TRETURNING; }

/* USING is reserved, as in PostgreSQL: after the target of DELETE FROM a plain word could be the
   alias of the target or the start of the USING list, and one token of lookahead cannot tell them apart. */
{TUsing} { return (int)Token.TUSING; }

/* LATERAL is reserved, as in PostgreSQL: in a FROM list, a plain word before a parenthesis would read
   as the name of a table function. */
{TLateral} { return (int)Token.TLATERAL; }

/* The clock words of the SQL standard are reserved, as in PostgreSQL: without parentheses each one is a
   call of the function with its name. A plain word would read as a column, so the choice between the two
   would depend on the tables of the statement. The token keeps the text as written, because a name after
   a dot (t.current_date) and a select alias (AS current_date) still use it as a name. */
{TCurrentDate} { yylval.s = yytext; return (int)Token.TCURRENT_DATE; }

{TCurrentTimestamp} { yylval.s = yytext; return (int)Token.TCURRENT_TIMESTAMP; }

{TLocalTimestamp} { yylval.s = yytext; return (int)Token.TLOCALTIMESTAMP; }

{TCurrentTime} { yylval.s = yytext; return (int)Token.TCURRENT_TIME; }

{TLocalTime} { yylval.s = yytext; return (int)Token.TLOCALTIME; }

{TAt} { return (int)Token.TAT; }

{TAdd} { return (int)Token.TADD; }

/* Dollar-quoted text, as in CREATE FUNCTION ... AS $$ body $$. The opening quote starts the state and
   the same quote ends it. Inside, a quote with another tag is text; only its last '$' is given back
   to the scanner, because that '$' can start the closing quote ("$a$$" holds "$a" and then "$$").
   The catch-all rule at the end does not apply in this state, so every character is kept. */
{DollarQuote}               { BeginDollarQuote(yytext); yy_push_state(DOLLARQUOTE); }
<DOLLARQUOTE>{DollarQuote}  { if (EndsDollarQuote(yytext)) { yy_pop_state(); yylval.s = TakeDollarQuote(); return (int)Token.TDOLLARQUOTED; } AppendDollarQuote(yytext.Substring(0, yyleng - 1)); yyless(yyleng - 1); }
<DOLLARQUOTE>[^$]+          { AppendDollarQuote(yytext); }
<DOLLARQUOTE>"$"            { AppendDollarQuote(yytext); }

"/*"                        { yy_push_state(BLOCKCOMMENT); }

<BLOCKCOMMENT>"*/"          { yy_pop_state(); }
<BLOCKCOMMENT>[^*\n]+       { /* skip block comment body */ }
<BLOCKCOMMENT>"*"           { /* lone star, not followed by slash */ }
<BLOCKCOMMENT>\n            { /* skip newline in block comment */ }

{TMult} { return (int)Token.TMULT; }

{TDiv} { return (int)Token.TDIV; }

{TMod} { return (int)Token.TMOD; }

{TColonColon} { return (int)Token.TCOLONCOLON; }

/* The jsonb operators of PostgreSQL. Longest match makes `->>` win over `->`, `#>>` over `#>`, and
   `?|` / `?&` over `?`. `#-` (delete path) wins over `#` (XOR) followed by a negative number, as in
   PostgreSQL: `x #-1` is the jsonb operator, and XOR with -1 needs a space, `x # -1`. `@>` cannot
   collide with a placeholder, which needs a name character after `@`.

   `<@` is the one that can: `x<@p` has always meant `x < @p`. So `<@` is a token only when the next
   character cannot start a placeholder name; otherwise the input lexes as `<` and a placeholder, as
   before. `x <@ y` and `x <@'{}'` are the operator. */
{TJsonFieldText} { return (int)Token.TJSONFIELDTEXT; }

{TJsonField} { return (int)Token.TJSONFIELD; }

{TJsonPathText} { return (int)Token.TJSONPATHTEXT; }

{TJsonPath} { return (int)Token.TJSONPATH; }

{TJsonDeletePath} { return (int)Token.TJSONDELETEPATH; }

{TJsonContains} { return (int)Token.TJSONCONTAINS; }

"<@"/[^a-zA-Z0-9_] { return (int)Token.TJSONCONTAINEDBY; }

{TJsonExistsAny} { return (int)Token.TJSONEXISTSANY; }

{TJsonExistsAll} { return (int)Token.TJSONEXISTSALL; }

{TJsonExists} { return (int)Token.TJSONEXISTS; }

/* `||` and `|` are two tokens; longest match reads `||` as concatenation. `<<` and `>>` likewise
   win over `<`, `<=`, `<>`, `>` and `>=`. `#` is XOR, never a comment: the only comments are `--`
   and the block comment. */
{TConcat} { return (int)Token.TCONCAT; }

{TBitOr} { return (int)Token.TBITOR; }

{TBitAnd} { return (int)Token.TBITAND; }

{TBitXor} { return (int)Token.TBITXOR; }

";" { return (int)Token.TSEMICOLON; }

{TCaret} { return (int)Token.TCARET; }

{TShiftLeft} { return (int)Token.TSHIFTLEFT; }

{TShiftRight} { return (int)Token.TSHIFTRIGHT; }

{LineComment}               /* skip */

{TMinus} { return (int)Token.TMINUS; }

{TComma} { return (int)Token.TCOMMA; }

{TBetween} { return (int)Token.TBETWEEN; }

{TAnd} { return (int)Token.TAND; }

{TOn} { return (int)Token.TON; }

{TIn} { return (int)Token.TIN; }

{TOr} { return (int)Token.TOR; }

{TEquals} { return (int)Token.TEQUALS; }

{TGreater} { return (int)Token.TGREATERTHAN; }

{TGreaterEquals} { return (int)Token.TGREATERTHANEQUALS; }

{TLess} { return (int)Token.TLESSTHAN; }

{TLessEquals} { return (int)Token.TLESSTHANEQUALS; }

{TNotEquals} { return (int)Token.TNOTEQUALS; }

{TNotEquals2} { return (int)Token.TNOTEQUALS; }

{TDot} { return (int)Token.TDOT; }

{TUser} { return (int)Token.TUSER; }

{TIdentified} { return (int)Token.TIDENTIFIED; }

{TWith} { return (int)Token.TWITH; }

{TGrants} { return (int)Token.TGRANTS; }

{TGrant} { return (int)Token.TGRANT; }

{TRevoke} { return (int)Token.TREVOKE; }

{TPrivileges} { return (int)Token.TPRIVILEGES; }

{TFor} { return (int)Token.TFOR; }

{TOver} { return (int)Token.TOVER; }

{TEscape} { yylval.s = yytext; return (int)Token.TESCAPE; }

{TViews} { return (int)Token.TVIEWS; }

{TView} { return (int)Token.TVIEW; }

{TMaterialized} { return (int)Token.TMATERIALIZED; }

{TRefresh} { return (int)Token.TREFRESH; }

{TSequences} { return (int)Token.TSEQUENCES; }

{TSequence} { return (int)Token.TSEQUENCE; }

/* An unquoted name@name pair, matched as ONE token so the '@' never reaches the parser.
   Without this rule "users@users_pkey" lexes as TIDENTIFIER("users") followed by
   TPLACEHOLDER("@users_pkey"), and PlaceholderCollector would then register "users_pkey"
   as a required bind parameter the user never wrote. GPLEX resolves by longest match, so
   this beats both {Identifier} and {Placeholder} here while leaving "= @p", "LIMIT @n"
   and "VALUES(@a, @b)" untouched: the rule fires only with an identifier character
   immediately before the '@'. The parser accepts the token in the SHOW ... FROM INDEX
   productions only, and splits it on '@' there.

   The index half admits a leading '~' so the primary index's internal name, "~pk", is
   writable — "t@~pk" would otherwise be a syntax error, and the internal spelling is the
   one SHOW INDEXES prints. It costs nothing elsewhere: '~' is not an identifier character
   and {Placeholder} does not match it, so "t@~pk" is an input that has no meaning today. */
{QualifiedIndex} { yylval.s = yytext; return (int)Token.TQUALIFIED_INDEX; }

{Identifier} { yylval.s = yytext; return (int)Token.TIDENTIFIER; }

{EscIdentifier} { yylval.s = yytext; return (int)Token.TESCAPED_IDENTIFIER; }

{BadEscIdentifier} { throw InvalidBacktickName(yytext); }

{Placeholder} { yylval.s = yytext; return (int)Token.TPLACEHOLDER; }

/* Every other character is an error. This rule must stay last, and it must stay: the scanner's default
   for a character no rule matches is to drop it and go on, so `a \\ - b` ran as `a - b`, and a stray
   character in an UPDATE still wrote the row. */
. { throw UnexpectedCharacter(yytext); }

%%