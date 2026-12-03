
import re

def check_csc_numbers(filepath):
    with open(filepath, 'r') as f:
        content = f.read()

    csc_matches = re.findall(r'CSC(\d+)', content)
    csc_numbers = sorted(list(set(int(n) for n in csc_matches)))

    expected = list(range(1, 513))
    missing = [n for n in expected if n not in csc_numbers]

    print(f"Total CSCs found: {len(csc_numbers)}")
    if missing:
        print(f"Missing CSCs: {missing[:10]}...")
    else:
        print("All CSCs 1-512 found.")

if __name__ == "__main__":
    check_csc_numbers("/Users/anthonyfong/Documents/Neuralynx/Base Configs/Base_512_CSC.cfg")
