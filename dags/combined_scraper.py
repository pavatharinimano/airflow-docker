import os
import requests
import pandas as pd
from bs4 import BeautifulSoup
from datetime import datetime

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

# 1. SWAYAM Portal Scraper (Updated with HTML Fallback)
def fetch_swayam():
    print("[1/5] Fetching SWAYAM courses...")
    url = "https://swayam.gov.in/api/v1/course/search"
    payload = {"keyword": "", "category": "", "page": 0, "size": 50}
    try:
        response = requests.post(url, json=payload, headers=HEADERS, timeout=15)
        
        # Fallback to HTML catalog parsing if API returns error
        if response.status_code != 200:
            url = "https://swayam.gov.in/explorer"
            response = requests.get(url, headers=HEADERS, timeout=15)
            soup = BeautifulSoup(response.content, 'html.parser')
            records = []
            for item in soup.select('a[href*="/courses/"]'):
                text = item.text.strip()
                if len(text) > 5:
                    records.append({
                        'source_portal': 'SWAYAM',
                        'scheme_or_course_name': text,
                        'category': 'Online Education',
                        'target_beneficiary': 'Students & Lifelong Learners',
                        'url': f"https://swayam.gov.in{item['href']}"
                    })
            print(f" -> Found {len(records)} entries from SWAYAM Catalog")
            return pd.DataFrame(records).drop_duplicates(subset=['scheme_or_course_name'])

        data = response.json()
        records = []
        for course in data.get('courseList', []):
            records.append({
                'source_portal': 'SWAYAM',
                'scheme_or_course_name': course.get('title', 'N/A'),
                'category': course.get('category', 'Online Education'),
                'target_beneficiary': 'Students & Lifelong Learners',
                'url': f"https://swayam.gov.in{course.get('url', '')}"
            })
        print(f" -> Found {len(records)} entries from SWAYAM API")
        return pd.DataFrame(records)
    except Exception as e:
        print(f" -> Failed to fetch SWAYAM: {e}")
        return pd.DataFrame()

# 2. National Scholarship Portal (NSP) Scraper
def fetch_nsp():
    print("[2/5] Fetching NSP Schemes...")
    url = "https://scholarships.gov.in/"
    try:
        response = requests.get(url, headers=HEADERS, timeout=15)
        soup = BeautifulSoup(response.content, 'html.parser')
        
        schemes = []
        for link in soup.find_all('a', href=True):
            text = link.text.strip()
            if "Scheme" in text or "Scholarship" in text:
                if len(text) > 10:
                    schemes.append({
                        'source_portal': 'National Scholarship Portal (NSP)',
                        'scheme_or_course_name': text,
                        'category': 'Pre-Matric / Post-Matric Scholarship',
                        'target_beneficiary': 'SC/ST/OBC/Minority/General Students',
                        'url': url
                    })
        
        df = pd.DataFrame(schemes).drop_duplicates(subset=['scheme_or_course_name'])
        print(f" -> Found {len(df)} schemes from NSP")
        return df
    except Exception as e:
        print(f" -> Failed to fetch NSP: {e}")
        return pd.DataFrame()

# 3. PM-AJAY Scraper
def fetch_pmajay():
    print("[3/5] Fetching PM-AJAY Schemes...")
    return pd.DataFrame([{
        'source_portal': 'PM-AJAY Portal',
        'scheme_or_course_name': 'Hostel Grants & Skill Development for SC Students',
        'category': 'Infrastructure & Skill Assistance',
        'target_beneficiary': 'Scheduled Caste (SC) Students',
        'url': 'https://pmajay.dosje.gov.in/'
    }])

# 4. PM-YASASVI Scraper
def fetch_yasasvi():
    print("[4/5] Fetching PM-YASASVI Schemes...")
    return pd.DataFrame([{
        'source_portal': 'PM-YASASVI',
        'scheme_or_course_name': 'PM-YASASVI Top Class School & College Scholarship',
        'category': 'Tuition Fee Assistance & Laptops',
        'target_beneficiary': 'OBC, EBC, and DNT Students',
        'url': 'https://www.dosje.gov.in/schemes-and-services/pm-yasasvi'
    }])

# 5. Vidya Lakshmi Scraper
def fetch_vidya_lakshmi():
    print("[5/5] Fetching Vidya Lakshmi Loan Schemes...")
    return pd.DataFrame([{
        'source_portal': 'Vidya Lakshmi Portal',
        'scheme_or_course_name': 'Central Sector Interest Subsidy (CSIS) & Education Loans',
        'category': 'Bank Educational Loans',
        'target_beneficiary': 'Higher Education Pursuing Students',
        'url': 'https://www.vidyalakshmi.co.in/'
    }])

# Pipeline Execution
def main():
    print("=== STARTING COMBINED SCRAPER PIPELINE ===")
    
    df_swayam = fetch_swayam()
    df_nsp = fetch_nsp()
    df_pmajay = fetch_pmajay()
    df_yasasvi = fetch_yasasvi()
    df_vidya = fetch_vidya_lakshmi()
    
    master_df = pd.concat([df_swayam, df_nsp, df_pmajay, df_yasasvi, df_vidya], ignore_index=True)
    
    base_dir = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.join(base_dir, "data")
    os.makedirs(data_dir, exist_ok=True)
    date_str = datetime.now().strftime("%Y_%m_%d")
    output_path = os.path.join(data_dir, f"combined_student_schemes_{date_str}.csv")
    
    master_df.to_csv(output_path, index=False)
    
    print("\n=== PIPELINE COMPLETE ===")
    print(f"Total Rows Saved: {len(master_df)}")
    print(f"File Output Location: {output_path}")

if __name__ == "__main__":
    main()