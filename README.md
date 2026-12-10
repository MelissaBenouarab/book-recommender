# Book Recommender · Group 4

**Big Data with PySpark · group project · Subject 4**

> Replace **X** with your group number, in this file and in the file names.

You are the data team of a reading app. Users rate the books they read. The head of product asks:

> *"What do our readers like?"*

You answer with Spark: query 6 million ratings with the PySpark DataFrame API.

This README has two parts. **Part 1** tells you how to start: the team, the data, the setup, the files, the tasks and the rules. **Part 2** is your project report: fill it in as you finish each task. The full instructions are in your teacher's repository: [Overview & rules](https://github.com/HaboussiCodes/BigData_course/tree/main/projects/spark%2Bml) and [Subject 4](https://github.com/HaboussiCodes/BigData_course/tree/main/projects/spark%2Bml/subject-4-book-recommender).

# Part 1 · Getting started

## Team

| Member | Name | Student ID | GitHub username | Tasks |
|---|---|---|---|---|
| A |Mahdi Youcef |222233156914 |YCFM | 1-3: loading and cleaning, filtering and sorting, aggregation with `groupBy` |
| B | Bourou Mohamed Lamine|222233150207 |lamine-br422 | 4-5: joins, Spark SQL |
| C |Dabouz Younes |222233149207 |younesdabouz | 6-7: charts, window functions |
| D | Melissa Benouarab |222233149817 | MelissaBenouarab | 8:  performance experiment |
| E | | | | 9: to-read lists analysis |

Your teacher gives each member one block of tasks. Each member commits the code of their own block, but everyone must understand the whole project: at the oral check, the teacher can ask any member about any task.

### Week 1 checklist

- [ ] Create the repository **`book-recommender-group-X`** on GitHub, and add all the members and your teacher (`HaboussiCodes`).
- [ ] Commit this `README.md` and the `.gitignore`.
- [ ] Download the data into `data/` (section 1).
- [ ] Every member installs the software and passes the quick check (section 2).
- [ ] Member A pushes Task 1 first: all the other tasks start from its clean data.

## 1. Get the data

The [goodbooks-10k dataset](https://github.com/zygmuntz/goodbooks-10k) on GitHub, built from Goodreads. No account is needed. Run these commands from the repository folder; on Windows, run them in Git Bash, which comes with Git:

```bash
mkdir -p data && cd data
for f in ratings books to_read book_tags tags; do
  curl -O https://raw.githubusercontent.com/zygmuntz/goodbooks-10k/master/$f.csv
done
cd ..
```

| File | Content | Size |
|---|---|---|
| `ratings.csv` | `user_id`, `book_id`, `rating` (1 to 5) | 5,976,479 rows, 53,424 users, 10,000 books |
| `books.csv` | Titles, authors, publication year, Goodreads average rating | 10,000 rows |
| `to_read.csv` | `user_id`, `book_id` of books marked "to read" | 912,705 rows |
| `book_tags.csv` | `goodreads_book_id`, `tag_id`, `count` | 999,912 rows |
| `tags.csv` | `tag_id`, `tag_name` | 34,252 rows |

**Never commit the data:** `data/` is in `.gitignore`. Keep about 5 GB free for the raw files and the Parquet copies. If the connection is slow or blocked, one member downloads the files once and shares them inside the group (USB stick or shared drive), never through GitHub.

## 2. Set up your computer

The whole project runs on a laptop in `local[*]` mode: no cluster is needed. Every member installs the same versions.

| Software | Version | Install |
|---|---|---|
| Java (JDK) | 17, not 21 or later | [Temurin 17 LTS](https://adoptium.net) |
| Python | 3.11 | [python.org/downloads](https://www.python.org/downloads/) |
| PySpark and libraries | PySpark 3.5.x, pandas below 3 | `pip install "pyspark==3.5.*" "pandas<3" matplotlib pyarrow jupyter` |

**Quick check** (every member, in a terminal):

```bash
java -version      # must print 17.x
python --version   # 3.11.x
python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[*]').getOrCreate(); print('Spark', s.version, 'works'); s.stop()"
```

**First cell of the notebook:**

```python
import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable   # avoids worker errors on Windows
from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.master("local[*]").appName("project")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
```

The [Setup section](https://github.com/HaboussiCodes/BigData_course/tree/main/projects/spark%2Bml#setup) of the Overview & rules lists the common errors and their fixes (wrong Java version, `winutils`, `OutOfMemoryError`…).

## 3. Repository layout

```text
book-recommender-group-4/
├── README.md                       <- this file, completed as your report
├── Book_Recommender_Group4.ipynb   <- Tasks 1-7 and 9 (and 10 for G7)
├── output/                         <- charts, logs, screenshots
├── data/                           <- the dataset, never committed
└── .gitignore
```

The notebook has one markdown header per task, with the code, the outputs, the charts and your written analysis. It must run from top to bottom without errors. Write the Parquet copies of Tasks 1 and 9 inside `data/`, never in `output/`.

## 4. How to run

**Notebook:** start `jupyter notebook`, open `Book_Recommender_GroupX.ipynb`, then restart the kernel and run all the cells.

## 5. Tasks, owners and deadlines

| Task | What you do | Member | Push by |
|---|---|---|---|
| 1 | Load and clean: read the five files, repair `books.csv` (`escape='"'`), add `first_author` |A |- |
| 2 | Select, filter, sort: the best-rated books, books before 1900, Harry Potter |A| - |
| 3 | Aggregate: ratings per star, ratings per user, ratings per book |A |-|
| 4 | Joins: the most rated books, the most used tags, books nobody wants to read (`left_anti`) |B | -|
| 5 | Spark SQL: the 10 best authors | B| -|
| 6 | Charts: books per decade, ratings per book |C| - |
| 7 | Window functions: the top 3 books of each genre, each book's share of its author's ratings |C | - |
| 8 | Performance: `local[1]` against `local[*]`, CSV against Parquet | D | - |
| 9 |  o-read lists: identify the 10 most wanted books, the 10 books with the highest to-read / ratings ratio (at least 100 ratings), and analyse how the app could use these lists | E | - |

**Points (out 15):** 

## 6. Rules

- **Branches and Pull Requests:** one branch per task (`git checkout -b task6-yourname`), small commits as you progress, then a Pull Request to `main`, reviewed and merged by another member. One large commit at the end does not count.
- **Your name on your code:** every notebook cell and every script section starts with a header. If your name appears on no code, you are treated as a non-contributor.

  ```python
  # ============================================
  # Task 3: Aggregation with groupBy
  # Author: First Last (ID: 12345)
  # ============================================
  ```

- **Teacher access:** add your teacher (`HaboussiCodes`) as a collaborator of the repository during week 1.
- **Data:** never commit the data, the Parquet copies or any large file. GitHub refuses files larger than 100 MB.
- **AI tools:** allowed for debugging errors, conceptual explanations and comments. Generating a whole task or the whole pipeline is not allowed. At the oral check, a student who cannot explain their own code gets zero.
- **Oral check:** in the first lab session after the deadline, 15 minutes per group: a 5-minute demo of the results, then each member explains a part of their own code.

---

# Part 2 · Project report

> Fill in every section before the deadline. Replace the lines in *italics* and fill the empty cells. The numbers must be the same as in your notebook outputs. Save your charts in `output/`: the image links below already point there, so keep the same file names or change the links. The README report is worth 10 points: all sections present, clear conclusions.

## Executive summary

*2-3 sentences that answer the question of the scenario.*

## Phase A: main findings (Tasks 1-7)

### Task 1 · Load and clean

| Question | Answer |
|---|---|
| Rows of ratings.csv / books.csv / to_read.csv / book_tags.csv / tags.csv | 5,976,479 / 10,000 / 912,705 / 999,912 / 34,252 |
| Columns of books.csv read as strings without escape='"' | `average_rating`, `ratings_count`, `work_ratings_count`, `work_text_reviews_count` |
| The broken rows (book_id and title) | 6582: Ship's Boy"; 9265: ""The Lost Boy"" (incorrectly parsed titles) |

### Task 2 · Select, filter and sort

#### The 10 books with the highest Goodreads average_rating (at least 100,000 ratings_count)

| Title | Average rating | Ratings count |
|---|---:|---:|
| Harry Potter Boxset (Harry Potter, #1-7) | 4.74 | 190,050 |
| A Court of Mist and Fury (A Court of Thorns and Roses, #2) | 4.72 | 108,384 |
| The Way of Kings (The Stormlight Archive, #1) | 4.64 | 144,822 |
| Harry Potter and the Deathly Hallows (Harry Potter, #7) | 4.61 | 1,746,574 |
| Calvin and Hobbes | 4.61 | 117,788 |
| Clockwork Princess (The Infernal Devices, #3) | 4.59 | 162,099 |
| The Wise Man's Fear (The Kingkiller Chronicle, #2) | 4.57 | 245,686 |
| The Name of the Wind (The Kingkiller Chronicle, #1) | 4.55 | 400,101 |
| A Storm of Swords (A Song of Ice and Fire, #3) | 4.54 | 469,022 |
| The Nightingale | 4.54 | 253,606 |

#### Harry Potter books sorted by publication year

| Title | Publication year |
|---|---:|
| Harry Potter and the Sorcerer's Stone (Harry Potter, #1) | 1997 |
| Harry Potter and the Chamber of Secrets (Harry Potter, #2) | 1998 |
| Harry Potter Boxset (Harry Potter, #1-7) | 1998 |
| Harry Potter and the Prisoner of Azkaban (Harry Potter, #3) | 1999 |
| The Harry Potter Collection 1-4 (Harry Potter, #1-4) | 1999 |
| Harry Potter and the Goblet of Fire (Harry Potter, #4) | 2000 |
| The Magical Worlds of Harry Potter: A Treasury of Myths, Legends, and Fascinating Facts | 2001 |
| Harry Potter Schoolbooks Box Set: Two Classic Books from the Library of Hogwarts School of Witchcraft and Wizardry | 2001 |
| Harry Potter and the Order of the Phoenix (Harry Potter, #5) | 2003 |
| Harry Potter and the Chamber of Secrets: Sheet Music for Flute with C.D | 2003 |
| Harry Potter Boxed Set, Books 1-5 (Harry Potter, #1-5) | 2003 |
| Harry Potter and the Order of the Phoenix (Harry Potter, #5, Part 1) | 2003 |
| Harry Potter and Philosophy: If Aristotle Ran Hogwarts | 2004 |
| Harry Potter and the Half-Blood Prince (Harry Potter, #6) | 2005 |
| Harry Potter Collection (Harry Potter, #1-6) | 2005 |
| Harry Potter and the Deathly Hallows (Harry Potter, #7) | 2007 |
| Harry, a History: The True Story of a Boy Wizard, His Fans, and Life Inside the Harry Potter Phenomenon | 2008 |
| Harry Potter: Film Wizardry | 2010 |
| Harry Potter: A Pop-Up Book: Based on the Film Phenomenon | 2010 |
| The Unofficial Harry Potter Cookbook: From Cauldron Cakes to Knickerbocker Glory--More Than 150 Magical Recipes for Wizards and Non-Wizards Alike (Unofficial Cookbook) | 2010 |
| Harry Potter Page to Screen: The Complete Filmmaking Journey | 2011 |
| Harry Potter and the Cursed Child - Parts One and Two (Harry Potter, #8) | 2016 |

| Question | Answer |
|---|---|
| Books first published before 1900 | 379 |
| The 5 oldest books | The Epic of Gilgamesh (-1750), The Iliad/The Odyssey (-762), The Iliad (-750), The I Ching or Book of Changes (-750), The Odyssey (-720) |


### Task 3 · Aggregate with groupBy

The number and the share of ratings for each star, from 1 to 5.

| Rating | Number of ratings | Share (%) |
|---:|---:|---:|
| 1 | 124,195 | 2.08 |
| 2 | 359,257 | 6.01 |
| 3 | 1,370,916 | 22.94 |
| 4 | 2,139,018 | 35.79 |
| 5 | 1,983,093 | 33.18 |

| Question | Answer |
|---|---|
| Ratings per user: smallest / median / largest | 19 / 111 / 200 |


### Task 4 · Join tables

#### The 10 most rated books

| Title | Ratings | Dataset average rating | Goodreads average rating |
|---|---:|---:|---:|
| The Hunger Games (The Hunger Games, #1) | 22806 | 4.2797 | 4.34 |
| Harry Potter and the Sorcerer's Stone (Harry Potter, #1) | 21850 | 4.3514 | 4.44 |
| To Kill a Mockingbird | 19088 | 4.3294 | 4.25 |
| Twilight (Twilight, #1) | 16931 | 3.2143 | 3.57 |
| The Great Gatsby | 16604 | 3.7722 | 3.89 |
| Catching Fire (The Hunger Games, #2) | 16549 | 4.1334 | 4.30 |
| Mockingjay (The Hunger Games, #3) | 15953 | 3.8531 | 4.03 |
| Harry Potter and the Prisoner of Azkaban (Harry Potter, #3) | 15855 | 4.4187 | 4.53 |
| Harry Potter and the Chamber of Secrets (Harry Potter, #2) | 15657 | 4.2294 | 4.37 |
| The Hobbit | 15558 | 4.1485 | 4.25 |

#### The 10 most used tags

| Tag name | Total count |
|---|---:|
| to-read | 140718761 |
| currently-reading | 7507958 |
| favorites | 4503173 |
| fiction | 3688819 |
| fantasy | 3548157 |
| young-adult | 1848306 |
| classics | 1756920 |
| books-i-own | 1317235 |
| romance | 1231926 |
| owned | 1224279 |

| Question | Answer |
|---|---|
| Why can the two averages differ? | The dataset average is calculated using only the ratings in ratings.csv, while Goodreads' average rating is based on a different and generally larger set of ratings. Therefore, the two averages can differ. |
| Which of the top tags are not genres? | to-read, currently-reading, favorites, books-i-own and owned describe reading status, personal preferences or book ownership. Young-adult describes a target audience, while classics is a literary category. |
| Books that no user marked "to read" (left_anti) | 14 books. |

#### Books never marked "to read"

| Book ID | Title |
|---:|---|
| 3151 | Curious George Goes to the Hospital |
| 3539 | Rudolph the Red-Nosed Reindeer |
| 3996 | Krew elfów (Saga o Wiedźminie, #3) |
| 4206 | The Lion King: A little Golden Book |
| 4439 | Five Little Monkeys Jumping on the Bed |
| 5130 | Ayat-Ayat Cinta |
| 5898 | Sleeping Beauty: a Little Golden Book (Disney Princess) |
| 6262 | Frosty the Snow Man |
| 7330 | The Little Red Caboose (Little Golden Book) |
| 7803 | Kindle User's Guide |
| 8055 | The Frog and Toad Treasury: Frog and Toad are Friends/Frog and Toad Together/Frog and Toad All Year (Frog and Toad #1-3) |
| 9120 | Pinocchio |
| 9161 | Ouran High School Host Club, Vol. 3 (Ouran High School Host Club, #3) |
| 9426 | Maid for the Billionaire (Legacy Collection, #1) | 


### Task 5 · Best authors (Spark SQL)

The 10 authors with the highest average rating, among authors with at least 5 books and at least 10,000 ratings in the dataset.

#### SQL query

```sql
SELECT b.first_author,
       COUNT(DISTINCT b.book_id) AS number_of_books,
       COUNT(*) AS number_of_ratings,
       AVG(r.rating) AS avg_rating
FROM books b
INNER JOIN ratings r ON b.book_id = r.book_id
GROUP BY b.first_author
HAVING COUNT(DISTINCT b.book_id) >= 5
   AND COUNT(*) >= 10000
ORDER BY avg_rating DESC
LIMIT 10
```

#### Results

| First author | Number of books | Number of ratings | Average rating |
|---|---:|---:|---:|
| Sarah J. Maas | 13 | 10134 | 4.4002 |
| J.K. Rowling | 20 | 123781 | 4.3581 |
| Shel Silverstein | 7 | 21321 | 4.3204 |
| George R.R. Martin | 19 | 38434 | 4.2684 |
| Brandon Sanderson | 22 | 19749 | 4.2680 |
| J.R.R. Tolkien | 9 | 50202 | 4.2474 |
| J.D. Robb | 41 | 10363 | 4.2254 |
| Colleen Hoover | 16 | 12001 | 4.2104 |
| Jim Butcher | 25 | 24005 | 4.2022 |
| Richelle Mead | 22 | 19736 | 4.1996 |

### Task 6 · Books and ratings (charts)

#### Books per publication decade

![Books per publication decade](output/books_per_decade.png)

#### Ratings per book (log scale)

![Ratings per book](output/ratings_per_book.png)

#### Analysis

The first chart shows that most books in the dataset were published in the 2000s and 2010s, with 3,121 and 3,067 books respectively. Books published in earlier decades are much less represented. The second chart shows that most books receive a few hundred ratings, while a small number of books receive more than 10,000 ratings. The logarithmic scale makes this uneven distribution easier to visualise.

### Task 7 · Window functions

#### Top 3 best-rated books per genre

Books are considered part of a genre when their tag count is at least 100. Only books with at least 1,000 Goodreads ratings are included.

| Genre | Rank | Title | Average rating |
|---|---:|---|---:|
| Fantasy | 1 | Words of Radiance (The Stormlight Archive, #2) | 4.77 |
| Fantasy | 2 | Harry Potter Boxed Set, Books 1-5 (Harry Potter, #1-5) | 4.77 |
| Fantasy | 3 | Harry Potter Boxset (Harry Potter, #1-7) | 4.74 |
| Horror | 1 | The Kindly Ones (The Sandman #9) | 4.59 |
| Horror | 2 | Brief Lives (The Sandman #7) | 4.55 |
| Horror | 3 | The Green Mile, Part 6: Coffey on the Mile | 4.55 |
| Mystery | 1 | Harry Potter and the Deathly Hallows (Harry Potter, #7) | 4.61 |
| Mystery | 2 | The Annotated Sherlock Holmes: The Four Novels and the Fifty-Six Short Stories Complete (2 Volume Set) | 4.58 |
| Mystery | 3 | Skin Game (The Dresden Files, #15) | 4.55 |
| Romance | 1 | Crooked Kingdom (Six of Crows, #2) | 4.62 |
| Romance | 2 | Harry Potter and the Deathly Hallows (Harry Potter, #7) | 4.61 |
| Romance | 3 | Queen of Shadows (Throne of Glass, #4) | 4.60 |
| Science-fiction | 1 | The Way of Kings (The Stormlight Archive, #1) | 4.64 |
| Science-fiction | 2 | Clockwork Princess (The Infernal Devices, #3) | 4.59 |
| Science-fiction | 3 | The Last Question | 4.58 |

#### Share of each book in its author's ratings

| Author | Title | Ratings | Total author ratings | Share (%) |
|---|---|---:|---:|---:|
| Harper Lee | To Kill a Mockingbird | 19,088 | 21,321 | 89.53 |
| Harper Lee | Go Set a Watchman | 2,233 | 21,321 | 10.47 |
| Suzanne Collins | The Hunger Games (The Hunger Games, #1) | 22,806 | 58,698 | 38.85 |
| Suzanne Collins | Catching Fire (The Hunger Games, #2) | 16,549 | 58,698 | 28.19 |
| Suzanne Collins | Mockingjay (The Hunger Games, #3) | 15,953 | 58,698 | 27.18 |
| Suzanne Collins | The Hunger Games Trilogy Boxset (The Hunger Games, #1-3) | 1,144 | 58,698 | 1.95 |
| Suzanne Collins | Gregor the Overlander (Underland Chronicles, #1) | 776 | 58,698 | 1.32 |
| Suzanne Collins | Gregor and the Curse of the Warmbloods (Underland Chronicles, #3) | 405 | 58,698 | 0.69 |
| Suzanne Collins | Gregor and the Prophecy of Bane (Underland Chronicles, #2) | 381 | 58,698 | 0.65 |
| Suzanne Collins | Gregor and the Code of Claw (Underland Chronicles, #5) | 365 | 58,698 | 0.62 |
| Suzanne Collins | Gregor and the Marks of Secret (Underland Chronicles, #4) | 319 | 58,698 | 0.54 |

#### Which authors owe most of their ratings to one book?

The top three books of each genre were ranked using their Goodreads average ratings. Some books appear in multiple genres because the categories are based on user-assigned tags.

For Harper Lee, To Kill a Mockingbird represents 89.53% of her total ratings in the dataset. For Suzanne Collins, The Hunger Games represents 38.85% of her total ratings, while Catching Fire and Mockingjay also account for significant shares.

Therefore, Harper Lee depends much more on a single book than Suzanne Collins.
## Phase B: execution and performance (Tasks 8-9)

### Task 8 · Performance experiment

*Run time of Task 3 on the full data. Run each setting 3 times and give the average. Time an action (`count()`, `collect()` or a write), not a transformation.*

| Setting | Run 1 (s) | Run 2 (s) | Run 3 (s) | Average (s) |
|---|---|---|---|---|
| `local[1]`, `ratings.csv` | 10.51 | 9.97 | 9.85 | 10.11 |
| `local[*]`, `ratings.csv` | 2.86 | 2.46 | 2.17 | 2.49 |
| `local[*]`, Parquet copy | 1.48 | 0.58 | 0.53 | 0.86 |

*One or two sentences per result: what changed, and why.*
Performance analysis

Using local[*] instead of local[1] reduced the average execution time from 10.11 seconds to 2.49 seconds. because spark could use multiple CPU coresand that made the execution approximately 4.06 times faster.

Using Parquet instead of CSV reduced the average execution time from 2.49 seconds to 0.86 seconds. Parquet was approximately 2.90 times faster because its columnar storage format is optimized for analytical queries.

The first Parquet run was slower than the following runs, possibly because of JVM warm-up and file-system caching.

## Task 9· To-read lists

*The 10 most wanted books (marked "to read" by the most users), and the 10 books with the highest ratio of to-read count / number of ratings (at least 100 ratings).*

| Question | Answer |
|---|---|
| To-read entries that the same user also rated | |
| What kind of books have the highest ratio? | |

*3-4 sentences: how could the app use the to-read lists?*

## Member contributions

| Member | Name | Tasks | Commits | Pull Requests | What I did |
|---|---|---|---|---|---|
| A | Mahdi Youcef | 1-3 | 10 | 3 | Loaded and cleaned the data, filtered and sorted books, and performed aggregations using groupBy. |
| B | Bourou Mohamed Lamine | 4-5 | 8 | 2 | Performed inner and left anti joins, analysed books and tags, ranked the top 10 authors using Spark SQL, and documented the results. |
| C |Dabouz Younes | 6-7 |7|3|Created publication decade and ratings distribution charts, ranked books by genre using window functions, calculated each book's share of author ratings, and analysed the results. |
| D | Melissa Benouarab | 8 | 1 | 1 | Conducted the performance experiment by comparing Task 3 execution times using local[1] and local[*], with CSV and Parquet formats. Ran each configuration three times, calculated the averages, and analysed the results |
| E | | 9 | | | |
