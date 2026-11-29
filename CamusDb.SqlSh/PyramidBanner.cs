/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using Spectre.Console;

/// <summary>
/// The CamusDB pyramid that greets a user the first time the interactive shell starts.
/// </summary>
internal static class PyramidBanner
{
    // Each character of an art row takes its color from the code at the same position in the matching
    // shades row: d = dark face, f = face, m = mid (the circuit lines), l = light (the glowing bands),
    // w = white, space = no color. The art and the colors come from the CamusDB pyramid logo.
    internal static readonly string[] Art =
    [
        @"                              /\",
        @"                             /|/\\",
        @"                           /||\--|\",
        @"                         /||+|---*-|\",
        @"                        /||%%######\\\",
        @"                      =%%%%%%#######*+-\",
        @"                    ======%%#############=",
        @"                   /=======================",
        @"                 /%/|/%===============######\",
        @"               /-%+||/\\%%%#######-*#####\---\",
        @"              /%/\*%/%%%\|--+|||||###\#\#-##--#\",
        @"            =%%%%%%%%%%%%%#######-##\#\#+--##-*--\",
        @"          =======%%%%|\\|#-----|##|##|#*----##||--\",
        @"         /%=========%%%%|-#####|##|--|------=========",
        @"       /\*|%%%%========%/--------===================#\",
        @"     /\\%%\\\\\/%%=======================#############-\",
        @"    /\%%\\\%%%/\*|%%%=========#####|/#|####*|#-*------##-\",
        @"  /\%%%\\%%\*/%/%%\*\%%####*------/*\##\\####----------###\",
        @" /%%%\\%%%*%%/%|*\%%%\\----+####--#######\---###---------###\",
        @"   \\\%%\*\%|/\|%%%\\|---------##||##\##+*------###---------#\",
        @"      \\%%%|/%|%*\\%%#######--/*##|##*|###*--------####________",
        @"        \\\%%/%|\%%%%------####*##||##*|#####__________",
        @"           \\\|%%\\\#-----------###__________",
        @"              \\\%%%-####__________",
        @"                 \\______",
    ];

    internal static readonly string[] Shades =
    [
        @"                              mm",
        @"                             mmmmd",
        @"                           mmmmmmmm",
        @"                         mmmmmmmmwmmd",
        @"                        fmmffddddddmmm",
        @"                      lffffffdddddddwmmd",
        @"                    wwllllffdddddddddddddl",
        @"                   fllwwwwlllllllwwwwwwwwwl",
        @"                 mfmmmflllwwwwwlllllllddddddd",
        @"               mmfmmmmmmfffdddddddmwdddddmmmmm",
        @"              ffmmwfmfffmmmmmmmmmmdddmdmdmddmmdm",
        @"            lfffffffffffffdddddddmddmdmdmmmddmwmmm",
        @"          lwwllllffffmmmmdmmmmmmddmddmdwmmmmddmmmmm",
        @"         ffllwwwllllffffmmdddddmddmmmmmmmmmmllllwwwww",
        @"       fmwmfffflwwwwlllfmmmmmmmmmllllwwwwwwwwwlllllldd",
        @"     fmmffmmmmmmfflwwwwlllwwwwwwwwwwllllldddddddddddddmm",
        @"    mmffmmmfffmmwmffflwwwllllldddddmmdmddddwmdmwmmmmmmddmm",
        @"  fmfffmmffmwmfmffmwmffddddwmmmmmmmwmddmmddddmmmmmmmmmmdddm",
        @" ffffmmfffwffmfmwmfffmmmmmmmddddmmdddddddmmmmdddmmmmmmmmmdddm",
        @"   fffffmwmfmmmmfffmmmmmmmmmmmmddmmddmddmwmmmmmmdddmmmmmmmmmdd",
        @"      fffffmmfmfwmmffdddddddmmmwddmddwmdddwmmmmmmmmdddddddddddd",
        @"        fffffmfmmffffmmmmmmddddwddmmddwmddddddddddddddd",
        @"           fmfmffmmmdmmmmmmmmmmmddddddddddddd",
        @"              mfffffmdddddddddddddd",
        @"                 ffdddddd",
    ];

    // Face, line and band shades per palette. The wave is a pulse of light that runs down the pyramid,
    // not a change of hue: it makes the blues brighter, then settles back on the pyramid's own colors.
    private static readonly string[][] Palettes =
    [
        ["#4c46d6", "#2a9df4", "#5fd6ff"],
        ["#5a62e6", "#4cb4ff", "#8ee7ff"],
        ["#6f86f5", "#7ccaff", "#bff2ff"],
        ["#8fb0ff", "#b5e2ff", "#eefbff"],
        ["#6f86f5", "#7ccaff", "#bff2ff"],
        ["#5a62e6", "#4cb4ff", "#8ee7ff"],
        ["#4c46d6", "#2a9df4", "#5fd6ff"],
    ];

    private const string DarkFace = "#0c1c78";

    private const string White = "#eef8ff";

    // Shows the pyramid only on the first interactive start for this user, so later starts open
    // straight at the prompt. A marker file in the shell's per-user folder records that the art was
    // shown; deleting it shows the art again on the next start. A start that skipped the art (a narrow
    // terminal) does not count, and without a known per-user folder the art is never shown.
    public static async Task ShowOnce()
    {
        string marker = UserPaths.PyramidShownPath;

        // Without a home folder the per-user folder is a relative path, which would put the marker in
        // the current folder.
        if (!Path.IsPathRooted(marker) || File.Exists(marker))
            return;

        if (!await Print())
            return;

        try
        {
            UserPaths.EnsureStateDirectory();
            File.WriteAllBytes(marker, []);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // The art is cosmetic: a folder that cannot be written only means it shows again next time.
        }
    }

    // Prints the pyramid as colored ASCII art and returns whether it was printed. A terminal narrower
    // than the art skips it, because wrapped rows would break it. On an interactive terminal the art is
    // animated for about two seconds: the characters appear in random order, then a pulse of light runs
    // from the apex to the base and settles back on the pyramid's colors.
    private static async Task<bool> Print()
    {
        int width = 0;
        foreach (string line in Art)
            width = Math.Max(width, line.Length);

        if (AnsiConsole.Profile.Width < width)
            return false;

        Profile profile = AnsiConsole.Profile;
        if (!profile.Capabilities.Ansi || !profile.Capabilities.Interactive)
        {
            AnsiConsole.Write(Render((_, _) => 0, (_, _) => true));
            AnsiConsole.WriteLine();
            AnsiConsole.WriteLine();
            return true;
        }

        const int revealFrames = 8;
        const int frameDelayMs = 45;

        // Each cell appears on a random reveal frame. A fixed seed keeps the animation the same each time.
        Random random = new(7);
        int[][] revealFrame = new int[Art.Length][];
        for (int row = 0; row < Art.Length; row++)
        {
            revealFrame[row] = new int[Art[row].Length];
            for (int column = 0; column < Art[row].Length; column++)
                revealFrame[row][column] = random.Next(revealFrames);
        }

        // A row moves to the next palette every two frames and starts one frame later than the row
        // above it, so the light travels from the apex to the base.
        int lastPalette = Palettes.Length - 1;
        int waveFrames = 2 * lastPalette + Art.Length;

        await AnsiConsole.Live(Render((_, _) => 0, (_, _) => false))
            .StartAsync(async context =>
            {
                for (int frame = 0; frame < revealFrames; frame++)
                {
                    int shown = frame;
                    context.UpdateTarget(Render((_, _) => 0, (row, column) => revealFrame[row][column] <= shown));
                    await Task.Delay(frameDelayMs);
                }

                for (int frame = 0; frame <= waveFrames; frame++)
                {
                    int current = frame;
                    context.UpdateTarget(Render((row, _) => Math.Clamp((current - row) / 2, 0, lastPalette), (_, _) => true));
                    await Task.Delay(frameDelayMs);
                }
            });

        AnsiConsole.WriteLine();
        return true;
    }

    // Builds one frame of the pyramid. paletteAt picks the palette of each cell by row and column, and
    // visible decides whether a cell is drawn yet; a hidden cell is drawn as a space so the frame keeps
    // its shape. Runs of cells with the same color share one markup tag.
    private static Markup Render(Func<int, int, int> paletteAt, Func<int, int, bool> visible)
    {
        StringBuilder sb = new(Art.Length * 512);

        for (int row = 0; row < Art.Length; row++)
        {
            string line = Art[row];
            string shade = Shades[row];

            string? openColor = null;
            for (int column = 0; column < line.Length; column++)
            {
                bool drawn = shade[column] != ' ' && visible(row, column);

                string? color = !drawn ? null : shade[column] switch
                {
                    'd' => DarkFace,
                    'f' => Palettes[paletteAt(row, column)][0],
                    'm' => Palettes[paletteAt(row, column)][1],
                    'l' => Palettes[paletteAt(row, column)][2],
                    _ => White,
                };

                if (!string.Equals(color, openColor, StringComparison.Ordinal))
                {
                    if (openColor is not null)
                        sb.Append("[/]");
                    if (color is not null)
                        sb.Append('[').Append(color).Append(']');
                    openColor = color;
                }

                sb.Append(drawn ? Markup.Escape(line[column].ToString()) : " ");
            }

            if (openColor is not null)
                sb.Append("[/]");

            if (row < Art.Length - 1)
                sb.Append('\n');
        }

        return new Markup(sb.ToString());
    }
}
