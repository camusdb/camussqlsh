/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// GRANT and REVOKE EXECUTE, and SHOW GRANTS FOR PUBLIC, use the current database. The other grants name
// their object with its database, and go to the server with none.
public sealed class TestExecuteGrants
{
    private const string WithDatabase = "Endpoint=http://localhost:5096;Database=shop";

    private const string WithoutDatabase = "Endpoint=http://localhost:5096";

    [TestCase("GRANT EXECUTE ON FUNCTION f TO app")]
    [TestCase("revoke  execute on\nfunction f from public;")]
    [TestCase("GRANT EXECUTE ON EXTENSION shop.geo TO PUBLIC")]
    [TestCase("REVOKE EXECUTE ON PROCEDURE `p` FROM app")]
    // The server takes a list of privileges, and folds a repeated one.
    [TestCase("GRANT EXECUTE, EXECUTE ON FUNCTION shop.f TO PUBLIC")]
    [TestCase("revoke execute,execute on function f from public")]
    [TestCase("GRANT SELECT, EXECUTE ON PROCEDURE p TO app")]
    public void TestGrantOnAFunctionGoesToTheCurrentDatabase(string sql)
    {
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithDatabase), Is.False);
        Assert.That(SqlKind.IsDDL(sql), Is.True, "it goes with the DDL of the database, in the open transaction");

        // It needs no database of its own, because the name can have one.
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithoutDatabase), Is.True);
    }

    [TestCase("GRANT SELECT ON shop.* TO app")]
    [TestCase("GRANT SELECT ON function.* TO app")]
    [TestCase("REVOKE MONITOR ON *.* FROM app")]
    [TestCase("GRANT EXECUTE ON functions TO app")]
    [TestCase("GRANT SELECT, INSERT ON function.* TO app")]
    [TestCase("GRANT ALL PRIVILEGES ON shop.orders TO app")]
    [TestCase("CREATE USER app IDENTIFIED BY 'x'")]
    [TestCase("DROP DATABASE shop")]
    public void TestOtherServerStatementsGoWithNoDatabase(string sql)
    {
        Assert.That(SqlKind.RunsOnEndpoint(sql, WithDatabase), Is.True);
    }

    [TestCase("SHOW GRANTS FOR PUBLIC", false)]
    [TestCase("show grants  for `public`;", false)]
    [TestCase("SHOW GRANTS FOR publican", true)]
    [TestCase("SHOW GRANTS FOR app", true)]
    [TestCase("SHOW GRANTS", true)]
    public void TestOnlyTheGrantsOfPublicReadTheCurrentDatabase(string sql, bool withoutDatabase)
    {
        Assert.That(SqlKind.RunsWithoutDatabase(sql, WithDatabase), Is.EqualTo(withoutDatabase));
        Assert.That(SqlKind.RunsWithoutDatabase(sql, WithoutDatabase), Is.True);
        Assert.That(SqlKind.IsQueryable(sql), Is.True);
    }
}
