// Pixel sprites for the landing. Each string is one row; "." is transparent and
// every other character is a key into the palette passed to Painter.sprite.

export type Palette = Readonly<Record<string, string>>;

export const TATU_COLORS: Palette = {
  K: "#2A221B",
  S: "#A08C6C",
  s: "#BCA886",
  B: "#76664F",
  L: "#6B5D4A",
  H: "#C9A988",
  E: "#0B0B0C",
  T: "#76664F",
};

// Three-banded armadillo (tatu-bola), facing right, two walking frames.
export const TATU_WALK: readonly (readonly string[])[] = [
  [
    "........KKKKKKK...........",
    "......KKsSBsSBsKK.........",
    ".....KsSSBSSSBSSSK..KK....",
    "....KsSSSBSSSBSSSSKKHK....",
    "...KSSSSSBSSSBSSSSSKHK....",
    "...KSSSSSBSSSBSSSSKHHHK...",
    "..KSSSSSSBSSSBSSSSKHEHHK..",
    "..KSSSSSSBSSSBSSSSKHHHHHKK",
    ".KLLLLLLLLLLLLLLLLLKKHHKK.",
    "TTK.KK..KK....KK..KK.KK...",
    "T...K....K....K....K......",
  ],
  [
    "........KKKKKKK...........",
    "......KKsSBsSBsKK.........",
    ".....KsSSBSSSBSSSK..KK....",
    "....KsSSSBSSSBSSSSKKHK....",
    "...KSSSSSBSSSBSSSSSKHK....",
    "...KSSSSSBSSSBSSSSKHHHK...",
    "..KSSSSSSBSSSBSSSSKHEHHK..",
    "..KSSSSSSBSSSBSSSSKHHHHHKK",
    ".KLLLLLLLLLLLLLLLLLKKHHKK.",
    "TTK..KK..KK..KK..KK.......",
    "T.....K...K...K...K.......",
  ],
];

// Rolled into a ball; two frames so it reads as rolling.
export const TATU_BALL: readonly (readonly string[])[] = [
  [
    "...KKKK...",
    ".KKsSBsKK.",
    ".KsSBSSBK.",
    "KsSSBSSBSK",
    "KSSBSSSBSK",
    "KSSBSSSBSK",
    "KSSBSSBSSK",
    ".KSBSSBSK.",
    ".KKLLLLKK.",
    "...KKKK...",
  ],
  [
    "...KKKK...",
    ".KKsBSsKK.",
    ".KBSSBSSK.",
    "KsBSSBSSSK",
    "KSBSSSBSSK",
    "KSBSSSBSSK",
    "KSSBSSBSSK",
    ".KSBSSBSK.",
    ".KKLLLLKK.",
    "...KKKK...",
  ],
];

export const ENVELOPE_COLORS: Palette = { W: "#E9EEEA", F: "#5D685F" };
export const ENVELOPE_LIT: Palette = { W: "#74D3AE", F: "#0A2E22" };

export const ENVELOPE: readonly string[] = [
  "WWWWWWW",
  "WFWWWFW",
  "WWFWFWW",
  "WWWFWWW",
  "WWWWWWW",
];

// 3x5 digits plus "p", used for partition and offset labels.
export const GLYPHS: Readonly<Record<string, readonly string[]>> = {
  "0": ["###", "#.#", "#.#", "#.#", "###"],
  "1": [".#.", "##.", ".#.", ".#.", "###"],
  "2": ["###", "..#", "###", "#..", "###"],
  "3": ["###", "..#", ".##", "..#", "###"],
  "4": ["#.#", "#.#", "###", "..#", "..#"],
  "5": ["###", "#..", "###", "..#", "###"],
  "6": ["###", "#..", "###", "#.#", "###"],
  "7": ["###", "..#", ".#.", ".#.", ".#."],
  "8": ["###", "#.#", "###", "#.#", "###"],
  "9": ["###", "#.#", "###", "..#", "###"],
  p: ["...", "###", "#.#", "###", "#.."],
};
