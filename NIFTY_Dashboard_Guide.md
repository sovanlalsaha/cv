# Complete Beginner's Guide: NIFTY Stock Market Dashboard in Excel
### Zero Programming Knowledge Required

---

> **What you will build:** A live, auto-refreshing Excel dashboard that shows NIFTY options data — strike prices, OI changes, PCR, bias signal, VWAP — updated every few minutes during market hours, powered by Angel One's free API.

---

## Table of Contents
1. [What You Need (Full Checklist)](#1-what-you-need)
2. [Angel One API Setup (Step-by-Step with Screenshots Guide)](#2-angel-one-api-setup)
3. [Installing Python & Required Tools](#3-installing-python--required-tools)
4. [Excel Sheet Setup (Data Prep)](#4-excel-sheet-setup)
5. [Running the Dashboard Script](#5-running-the-dashboard-script)
6. [Understanding What You See](#6-understanding-what-you-see)
7. [Auto-Refresh / Automation](#7-auto-refreshautomation)
8. [Troubleshooting Common Errors](#8-troubleshooting-common-errors)
9. [Quick Reference Card](#9-quick-reference-card)

---

## 1. What You Need

Before starting, gather everything below. All items are free.

| Item | Where to Get It | Time |
|------|----------------|------|
| Windows PC (Windows 10 or 11) | Your computer | — |
| Microsoft Excel 2016 or newer | Already installed | — |
| Angel One Demat Account | angelone.in | 10 min |
| Angel One API Key | smartapi.angelbroking.com | 5 min |
| Python 3.11 (free software) | python.org | 5 min |
| The dashboard script file | `nifty_dashboard.py` | Already have |
| Google Authenticator app | Play Store / App Store | 2 min |

> **Important:** This dashboard is **read-only**. It only reads market data. It does NOT place any buy/sell orders. Your money is completely safe.

---

## 2. Angel One API Setup

### Step 2.1 — Create / Login to Your Angel One Account

1. Open your browser and go to **smartapi.angelbroking.com**
2. Click **"Sign Up"** if you don't have an account, or **"Sign In"** if you do
3. Enter your **Client ID** (e.g., `A123456`) and **Password**
4. Complete the OTP verification on your mobile number

---

### Step 2.2 — Generate Your API Key

Once logged in to SmartAPI portal:

1. Click on **"My Profile"** in the top-right corner
2. Scroll down to find **"Create New App"** or **"API Key"** section
3. Fill in the form:
   - **App Name:** Type anything — e.g., `MyDashboard`
   - **Redirect URL:** Type `https://localhost` (exact spelling)
   - **Purpose:** Select `Personal Use` or `Research`
4. Click **"Create App"**
5. You will see a box with your **API Key** — it looks like: `xXzAbcDe1234567`
6. **Copy this key and paste it in Notepad** — you will need it later

> **Keep your API Key private.** Never share it online or with anyone.

---

### Step 2.3 — Find Your Client ID and MPIN

| Credential | What It Is | Where to Find It |
|------------|-----------|-----------------|
| **Client ID** | Your Angel One account number | SMS from Angel One when account opened, or visible in Angel One app → Profile |
| **MPIN** | Your 4-digit PIN | The same 4-digit PIN you use in the **Angel One mobile app** to log in |
| **TOTP Secret** | A secret code for 2-step login | See Step 2.4 below |
| **API Key** | Generated in Step 2.2 | From SmartAPI portal |

> **WARNING about MPIN:** The MPIN is your **4-digit mobile app PIN** — NOT your 6-digit web login password. Using the wrong one gives error `AB7001`.

---

### Step 2.4 — Set Up TOTP (Google Authenticator)

TOTP is a one-time password that changes every 30 seconds. Angel One requires it for API login. Here's how to set it up:

**On your phone:**
1. Download **"Google Authenticator"** from Play Store / App Store
2. Open the app

**On your computer (Angel One SmartAPI portal):**
1. Go to **My Profile → Enable TOTP**
2. Click **"Enable TOTP"**
3. A **QR code** will appear on screen
4. ALSO look for a text that says **"Can't scan? Enter this key"** — there will be a long string like `JBSWY3DPEHPK3PXP` — **copy this into Notepad** — this is your **TOTP Secret**
5. Open Google Authenticator on your phone → tap **"+"** → **"Scan a QR code"**
6. Scan the QR code on your computer screen
7. A 6-digit code will appear in Google Authenticator
8. Enter that 6-digit code on the Angel One website to confirm TOTP is working
9. Click **Confirm / Enable**

**Your TOTP Secret** (the long text from step 4 above) goes into cell **B13** of your Excel file.

---

### Step 2.5 — Summary of All Credentials

Write these down (keep private!):

```
API Key:       ______________________________  (from Step 2.2)
Client ID:     ______________________________  (e.g., A123456)
MPIN:          ____  (4-digit mobile app PIN — NOT web password)
TOTP Secret:   ______________________________  (long text from Step 2.4)
```

---

## 3. Installing Python & Required Tools

### Step 3.1 — Install Python

1. Open your browser and go to **python.org/downloads**
2. Click the big yellow button **"Download Python 3.11.x"**
3. Run the downloaded file (`.exe`)
4. **IMPORTANT:** On the first screen, tick the checkbox that says **"Add Python to PATH"** before clicking Install
5. Click **"Install Now"**
6. Wait for it to finish → Click **"Close"**

**Verify Python is installed:**
1. Press `Windows key + R` on your keyboard
2. Type `cmd` and press Enter — a black window opens
3. Type this and press Enter:
   ```
   python --version
   ```
4. You should see something like: `Python 3.11.9`
   If you see an error, restart your computer and try again.

---

### Step 3.2 — Install Required Packages

In the same black command window, type each line below and press Enter after each one. Wait for it to finish before typing the next:

```
pip install smartapi-python
```
```
pip install pandas
```
```
pip install numpy
```
```
pip install xlwings
```
```
pip install pyotp
```
```
pip install openpyxl
```
```
pip install requests
```
```
pip install ntplib
```
```
pip install logzero
```

> Each install takes 10–60 seconds. You will see text scrolling — that is normal. Wait for it to stop before typing the next command.

**Shortcut — Install everything at once** (copy and paste this entire line):
```
pip install smartapi-python pandas numpy xlwings pyotp openpyxl requests ntplib logzero
```

---

### Step 3.3 — Place the Script File

1. Create a new folder on your Desktop called `NIFTY_Dashboard`
2. Copy the file `nifty_dashboard.py` into this folder
3. The full path should be: `C:\Users\YourName\Desktop\NIFTY_Dashboard\nifty_dashboard.py`

---

## 4. Excel Sheet Setup

### Step 4.1 — Create the Excel File

1. Open the `NIFTY_Dashboard` folder you created on Desktop
2. Right-click inside the folder → **New → Microsoft Excel Worksheet**
3. Name it exactly: `NIFTY_Dashboard.xlsx`
   - **Spelling must match exactly** — capital N, capital D, underscore between words
4. Double-click to open it in Excel

---

### Step 4.2 — Rename the First Sheet

At the bottom of Excel, you see tabs. The first tab says `Sheet1`.

1. Right-click on `Sheet1`
2. Click **"Rename"**
3. Type `DASHBOARD` (all capitals)
4. Press Enter

---

### Step 4.3 — Fill in the DASHBOARD Sheet

Click on each cell listed below and type the value shown. Click a cell by clicking on the letter/number reference box (top-left of Excel, shows the cell address like "A1") and typing the cell address, then press Enter to jump to it.

**Column A — Labels (what each row means):**

| Cell | Type This Exactly |
|------|-------------------|
| A1 | `=== NIFTY DASHBOARD SETTINGS ===` |
| A2 | `Symbol` |
| A3 | `Expiry Mode` |
| A4 | `Manual Expiry Date` |
| A5 | `Refresh Interval (minutes)` |
| A6 | `Strikes Above ATM` |
| A7 | `Strikes Below ATM` |
| A8 | `Auto Refresh` |
| A9 | `Broker` |
| A10 | `API Key` |
| A11 | `Client Code` |
| A12 | `MPIN (4-digit mobile PIN)` |
| A13 | `TOTP Secret` |

**Column B — Your Settings and Credentials:**

| Cell | Type This | What It Means |
|------|-----------|--------------|
| B2 | `NIFTY` | Which index to track |
| B3 | `AUTO` | Let the script pick the nearest expiry |
| B4 | *(leave empty)* | Only needed if B3 is MANUAL |
| B5 | `5` | Refresh every 5 minutes |
| B6 | `5` | Show 5 strikes above current price |
| B7 | `5` | Show 5 strikes below current price |
| B8 | `YES` | Enable auto-refresh |
| B9 | `ANGELONE` | Your broker |
| B10 | `your API key here` | Paste your actual API key from Step 2.2 |
| B11 | `your client ID here` | Paste your actual Client ID (e.g., A123456) |
| B12 | `1234` | Your 4-digit MPIN (replace with actual PIN) |
| B13 | `your TOTP secret here` | Paste the TOTP secret from Step 2.4 |

---

### Step 4.4 — Format the DASHBOARD Sheet (Optional but Recommended)

To make it look professional:

1. Click on cell **A1**, then drag to **B13** to select all filled cells
2. Press `Ctrl + T` to make it a Table (click OK on the popup)
3. Select column A → Right-click → **Column Width** → type `35` → OK
4. Select column B → Right-click → **Column Width** → type `45` → OK
5. Click on cells **B10 to B13** → Right-click → **Format Cells → Number Tab → Text** → OK
   (This prevents Excel from changing your API key/secret)

---

### Step 4.5 — Create the Other Sheets (Optional Pre-setup)

The script creates these sheets automatically when it runs. But if you want to see them beforehand:

1. Click the `+` button next to the DASHBOARD tab at the bottom of Excel
2. Add sheets named exactly (one at a time):
   - `CURRENT_SNAPSHOT`
   - `PREVIOUS_SNAPSHOT`
   - `COMPARISON`
   - `HISTORY_LOG`
   - `STARTUP_CHECKLIST`
   - `SETTINGS_HELP`

---

### Step 4.6 — Save the Excel File

Press `Ctrl + S` to save.

> **IMPORTANT:** Keep the Excel file **open** the entire time the dashboard is running. The Python script talks to Excel live — it cannot write to a closed file.

---

## 5. Running the Dashboard Script

### Step 5.1 — Open Command Prompt in Your Folder

1. Open the `NIFTY_Dashboard` folder on your Desktop
2. Click on the address bar at the top of the folder window (it shows the path like `C:\Users\...`)
3. Type `cmd` and press Enter — a black command window opens **already inside your folder**

---

### Step 5.2 — Run the Script

In the command window, type this and press Enter:

```
python nifty_dashboard.py
```

**What happens next:**
- The script runs a startup checklist (takes 10–30 seconds)
- It connects to Angel One using your credentials
- It fetches NIFTY option chain data
- It writes all data into your Excel sheets
- It waits (for the interval you set in B5) and repeats

You will see messages like:
```
[INFO] NiftyDashboard: Connected to Angel One successfully
[INFO] NiftyDashboard: Fetched 22 strikes for expiry 2024-12-26
[INFO] NiftyDashboard: Dashboard written to NIFTY_Dashboard.xlsx
[INFO] NiftyDashboard: Next refresh in 5 minutes...
```

---

### Step 5.3 — Switch to Excel and See the Data

1. Click on your `NIFTY_Dashboard.xlsx` in the taskbar
2. Click the `CURRENT_SNAPSHOT` tab — you will see live option chain data
3. Click the `COMPARISON` tab — you will see changes from last refresh
4. Click the `STARTUP_CHECKLIST` tab — you will see all system checks (should all be green)

---

## 6. Understanding What You See

### CURRENT_SNAPSHOT Sheet

| Column | What It Means |
|--------|--------------|
| Strike | The option strike price (e.g., 23500, 23550) |
| CE OI | Call option Open Interest (number of active contracts) |
| CE OI Chg | How much Call OI changed since last refresh |
| CE LTP | Current price of Call option |
| CE Vol | Call trading volume today |
| PE OI | Put option Open Interest |
| PE OI Chg | How much Put OI changed since last refresh |
| PE LTP | Current price of Put option |
| PE Vol | Put trading volume today |
| PCR | Put-Call Ratio for this strike |

### COMPARISON Sheet

| Column | What It Means |
|--------|--------------|
| Signal | BULLISH / BEARISH / NEUTRAL — direction hint |
| Score | Composite score (positive = bullish, negative = bearish) |
| ATM Strike | The strike price closest to current NIFTY spot price |
| VWAP | Volume-Weighted Average Price of NIFTY |
| Bias | Overall market bias based on OI patterns |

### Reading the Bias Signal

| What You See | What It Means |
|-------------|--------------|
| STRONG BULLISH | Large participants appear to be positioned for upside |
| BULLISH | Mild bullish positioning pattern detected |
| NEUTRAL | No clear directional pattern |
| BEARISH | Mild bearish positioning pattern detected |
| STRONG BEARISH | Large participants appear positioned for downside |

> **Disclaimer:** These signals are based on option OI patterns and are educational indicators only. They do NOT constitute buy/sell advice. Always consult a SEBI-registered advisor before trading.

---

## 7. Auto-Refresh / Automation

### Option A — Keep the Script Running (Simplest Method)

The script already loops automatically. Once you run it (Step 5), it:
1. Fetches data
2. Writes to Excel
3. Waits for the interval (set in B5, default = 5 minutes)
4. Repeats automatically

**You only need to keep two things open:**
- The black command window (do not close it)
- The Excel file

---

### Option B — Auto-Start with Windows (Advanced)

To make the dashboard start automatically when you turn on your computer:

1. Press `Windows key + R` → type `shell:startup` → press Enter
2. A folder opens — this is your Windows Startup folder
3. Right-click inside → **New → Shortcut**
4. In the location field, paste this (replace `YourName` with your Windows username):
   ```
   cmd /k "cd C:\Users\YourName\Desktop\NIFTY_Dashboard && python nifty_dashboard.py"
   ```
5. Click Next → Name it `NIFTY Dashboard` → Click Finish

Now every time Windows starts, the dashboard starts automatically.

---

### Option C — Windows Task Scheduler (Most Reliable)

1. Press `Windows key` → search for **"Task Scheduler"** → open it
2. Click **"Create Basic Task"** on the right side
3. Fill in:
   - Name: `NIFTY Dashboard`
   - Trigger: **"Daily"** → Set time to `09:10 AM` (5 minutes before market opens)
4. Action: **"Start a program"**
   - Program: `python`
   - Arguments: `nifty_dashboard.py`
   - Start in: `C:\Users\YourName\Desktop\NIFTY_Dashboard`
5. Click Finish

---

### About the `=PY()` Function in Excel

> **Important clarification:** The `=PY()` function is a **Microsoft 365 feature** available only in newer Excel 365 subscriptions (as of 2024, rolling out gradually). It lets you write Python code directly inside an Excel cell.

**This dashboard does NOT use `=PY()`** — it uses a method called **xlwings** which is more powerful, more reliable, and works on any Excel version (2016, 2019, 2021, or 365).

**Why xlwings is better for this dashboard:**
- Works on Excel 2016, 2019, 2021, and 365
- Can update hundreds of cells at once in milliseconds
- Does not require a Microsoft 365 subscription
- Handles real-time loops natively

**If you DO have Microsoft 365 and want to use `=PY()` for simple queries**, here is an example you could type into an Excel cell:

```python
=PY(
import requests
response = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/%5ENSEI")
data = response.json()
price = data["chart"]["result"][0]["meta"]["regularMarketPrice"]
price
)
```

However, for the full dashboard with Angel One API, options data, and auto-refresh — use the provided script as described in this guide.

---

## 8. Troubleshooting Common Errors

### Error: `AB7001`
**Cause:** Wrong MPIN entered in cell B12
**Fix:** Make sure B12 contains your **4-digit mobile app PIN**, not your 6-digit web login password

---

### Error: `ModuleNotFoundError: No module named 'SmartApi'`
**Cause:** The smartapi-python package was not installed correctly
**Fix:** Open Command Prompt and run:
```
pip install smartapi-python --force-reinstall
```

---

### Error: `Cannot find NIFTY_Dashboard.xlsx`
**Cause:** The script is running from a different folder, or the Excel file name has a typo
**Fix:**
1. Make sure the Excel file is named exactly `NIFTY_Dashboard.xlsx`
2. Make sure you opened Command Prompt from inside the `NIFTY_Dashboard` folder (Step 5.1)

---

### Error: `TOTP verification failed`
**Cause:** TOTP secret in B13 is wrong, or TOTP is not enabled on Angel One
**Fix:**
1. Log in to Angel One SmartAPI portal
2. Go to Profile → TOTP
3. Disable and re-enable TOTP
4. Copy the new secret text carefully (no spaces at start or end)
5. Paste into B13

---

### Error: `xlwings cannot connect to Excel`
**Cause:** Excel is not open, or the file is not open
**Fix:** Open `NIFTY_Dashboard.xlsx` in Excel first, then run the script

---

### Error: `pip is not recognized`
**Cause:** Python was installed without checking "Add to PATH"
**Fix:**
1. Go to Windows Settings → Apps → Find Python → Uninstall
2. Re-download from python.org
3. Install again — **this time check "Add Python to PATH" on the first screen**

---

### Data shows but never updates
**Cause:** Script stopped running or the command window was closed
**Fix:** Check the black command window — if it shows an error, read it and refer to this troubleshooting section. Re-run `python nifty_dashboard.py`

---

### Market hours reminder
The script only fetches live data during NSE market hours:
- **Market opens:** 9:15 AM IST
- **Market closes:** 3:30 PM IST
- Outside these hours, you will see last available data or waiting messages

---

## 9. Quick Reference Card

Cut out or screenshot this section for easy reference:

```
┌─────────────────────────────────────────────────┐
│         NIFTY DASHBOARD — QUICK REFERENCE        │
├─────────────────────────────────────────────────┤
│  EXCEL FILE NAME: NIFTY_Dashboard.xlsx           │
│  MUST BE OPEN while script runs                  │
├─────────────────────────────────────────────────┤
│  DASHBOARD CELLS TO FILL:                        │
│  B2  = NIFTY                                     │
│  B3  = AUTO                                      │
│  B5  = 5  (refresh interval in minutes)          │
│  B6  = 5  (strikes above ATM)                    │
│  B7  = 5  (strikes below ATM)                    │
│  B8  = YES                                       │
│  B9  = ANGELONE                                  │
│  B10 = Your API Key                              │
│  B11 = Your Client ID (e.g., A123456)            │
│  B12 = Your 4-digit MPIN (mobile app PIN only!)  │
│  B13 = Your TOTP Secret                          │
├─────────────────────────────────────────────────┤
│  TO RUN:                                         │
│  1. Open NIFTY_Dashboard.xlsx in Excel           │
│  2. Open Command Prompt in script folder         │
│  3. Type: python nifty_dashboard.py              │
│  4. Press Enter                                  │
│  5. Switch to Excel to see live data             │
├─────────────────────────────────────────────────┤
│  SHEETS:                                         │
│  DASHBOARD         → Your settings               │
│  STARTUP_CHECKLIST → System health checks        │
│  CURRENT_SNAPSHOT  → Live option chain           │
│  PREVIOUS_SNAPSHOT → Last refresh data           │
│  COMPARISON        → Changes + Bias signal       │
│  HISTORY_LOG       → All past readings           │
│  SETTINGS_HELP     → Explanations                │
├─────────────────────────────────────────────────┤
│  COMMON FIX: If error AB7001 → Check B12         │
│  Use MPIN (mobile 4-digit PIN), NOT web password │
├─────────────────────────────────────────────────┤
│  DISCLAIMER: For educational use only.           │
│  Not financial advice. Past OI patterns do       │
│  not guarantee future price movement.            │
└─────────────────────────────────────────────────┘
```

---

## Final Checklist Before First Run

Go through this list top to bottom:

- [ ] Angel One account is active and I can log into the mobile app
- [ ] I have visited smartapi.angelbroking.com and generated an API Key
- [ ] I have noted my Client ID (format: letter + numbers, e.g., A123456)
- [ ] I know my 4-digit MPIN (mobile app PIN — NOT web password)
- [ ] I have enabled TOTP on Angel One portal and noted the TOTP Secret
- [ ] Google Authenticator is set up on my phone and showing a 6-digit code for Angel One
- [ ] Python 3.11 is installed and `python --version` works in Command Prompt
- [ ] All 9 packages are installed (pip install command completed without errors)
- [ ] The folder `NIFTY_Dashboard` exists on Desktop with `nifty_dashboard.py` inside
- [ ] `NIFTY_Dashboard.xlsx` is in the same folder as the script
- [ ] All credentials are filled into cells B10, B11, B12, B13 of the DASHBOARD sheet
- [ ] The Excel file is currently open
- [ ] Command Prompt is open inside the `NIFTY_Dashboard` folder

**If all boxes are checked → Run `python nifty_dashboard.py` and enjoy your dashboard!**

---

*Guide version: March 2026 | Compatible with Angel One SmartAPI v2+ | Python 3.11+*
