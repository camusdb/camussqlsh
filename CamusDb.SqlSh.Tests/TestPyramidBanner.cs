/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

namespace CamusDb.SqlSh.Tests;

// The pyramid banner colors each art character from the code at the same position in its shades row.
// A row changed in one array and not in the other would stop the shell with an index error on the
// first interactive start.
public sealed class TestPyramidBanner
{
    [Test]
    public void TestEachArtRowHasShadesRowOfSameLength()
    {
        Assert.That(PyramidBanner.Shades, Has.Length.EqualTo(PyramidBanner.Art.Length));

        for (int row = 0; row < PyramidBanner.Art.Length; row++)
            Assert.That(PyramidBanner.Shades[row], Has.Length.EqualTo(PyramidBanner.Art[row].Length), $"row {row}");
    }

    [Test]
    public void TestOnlyBlankCellsHaveNoColor()
    {
        for (int row = 0; row < PyramidBanner.Art.Length; row++)
        {
            string line = PyramidBanner.Art[row];
            string shade = PyramidBanner.Shades[row];

            for (int column = 0; column < line.Length; column++)
            {
                Assert.That(shade[column] == ' ', Is.EqualTo(line[column] == ' '), $"row {row}, column {column}");
                Assert.That(" dfmlw", Does.Contain(shade[column]), $"row {row}, column {column}");
            }
        }
    }

    [Test]
    public void TestArtFitsEightyColumnTerminal()
    {
        Assert.That(PyramidBanner.Art.Max(line => line.Length), Is.LessThanOrEqualTo(80));
    }
}
