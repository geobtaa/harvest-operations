import pandas as pd
import re


def load_theme_map(themes_csv_path) -> dict[str, str]:
    """Map each lowercase keyword to its theme. Return an empty map if it cannot be read."""
    theme_map = {}
    try:
        themes_df = pd.read_csv(themes_csv_path, dtype=str).fillna('')
        for _, row in themes_df.iterrows():
            for keyword in row['Keyword'].split('|'):
                clean_keyword = keyword.strip().lower()
                if clean_keyword:
                    theme_map[clean_keyword] = row['Theme']
        print(f"[Base] Successfully loaded {len(theme_map)} theme keyword mappings.")
    except FileNotFoundError:
        print(f"[Base] Warning: Themes CSV not found at {themes_csv_path}. Themes will not be derived.")
    except Exception as e:
        print(f"[Base] Error loading themes CSV: {e}")
    return theme_map


def derive_themes_from_keywords(df: pd.DataFrame, theme_map: dict) -> pd.DataFrame:
    """
    Derives a 'Theme' by matching keywords from a provided map against
    the DataFrame's 'Title', 'Keyword', and 'Subject' fields. When a row has no
    'Title' yet, its 'Alternative Title' is used.

    Args:
        df (pd.DataFrame): The DataFrame to process.
        theme_map (dict): A dictionary mapping a lowercase keyword to its corresponding theme.

    Returns:
        pd.DataFrame: The DataFrame with an added 'Theme' column.
    """
    if not theme_map:
        print("[Themes] Theme map is empty or not provided. Skipping theme derivation.")
        return df

    # Normalize Unicode case variants in both the configured keywords and source
    # text. For example, Python's case-insensitive regex considers the long s
    # ("ſ") equivalent to "s", but returns the source spelling from findall().
    # Casefolding first ensures that a match such as "coaſt" can be looked up as
    # the configured keyword "coast".
    normalized_theme_map = {
        str(keyword).casefold(): theme for keyword, theme in theme_map.items()
    }

    # Pre-compile regex for all keywords for efficiency
    # This creates a single, large regex pattern like: \b(keyword1|keyword2|...)\b
    # It's much faster than iterating and checking one by one in a loop.
    regex_pattern = (
        r"\b("
        + "|".join(re.escape(keyword) for keyword in normalized_theme_map)
        + r")\b"
    )
    keyword_regex = re.compile(regex_pattern)

    def _find_themes_for_row(row):
        # Combine text from Title, Keyword, and Subject for a comprehensive search
        # Several harvesters build Title after this step, so use the source title.
        title = row.get('Title')
        if pd.isna(title) or not str(title).strip():
            title = row.get('Alternative Title', '')
        title_text = str(title)
        keyword_text = str(row.get('Keyword', ''))
        subject_text = str(row.get('Subject', ''))
        search_text = " ".join([title_text, keyword_text, subject_text]).casefold()
        
        if not search_text.strip():
            return None

        # Find all non-overlapping matches for the keywords in the search text
        found_keywords = set(keyword_regex.findall(search_text))
        
        if not found_keywords:
            return None

        # Map the found keywords back to their themes using the theme_map
        # Use a set to automatically handle cases where different keywords map to the same theme
        matched_themes = {
            theme
            for keyword in found_keywords
            if (theme := normalized_theme_map.get(keyword)) is not None
        }
        
        if matched_themes:
            # Return a sorted, pipe-separated string of unique themes
            return '|'.join(sorted(list(matched_themes)))
        
        return None

    print("[Themes] Deriving themes from Title, Keyword, and Subject fields...")
    df['Theme'] = df.apply(_find_themes_for_row, axis=1)
    
    return df
