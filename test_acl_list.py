"""
Quick test script to check ACL listing functionality
"""
import requests
from requests.auth import HTTPBasicAuth

# Test with admin credentials
url = "http://127.0.0.1:8002/acls/"
auth = HTTPBasicAuth("admin", "admin-secret")

print("Testing ACL listing with admin credentials...")
print(f"URL: {url}")
print(f"Auth: admin / admin-secret")
print("-" * 50)

try:
    response = requests.get(url, auth=auth)
    print(f"Status Code: {response.status_code}")
    print(f"Response Headers: {dict(response.headers)}")
    print(f"Response Body: {response.text}")
    
    if response.status_code == 200:
        print("\n✓ SUCCESS: ACLs listed successfully")
        acls = response.json()
        print(f"Number of ACLs: {len(acls)}")
        if acls:
            print("\nFirst ACL:")
            print(acls[0])
    else:
        print(f"\n✗ FAILED: {response.status_code}")
        
except Exception as e:
    print(f"\n✗ ERROR: {str(e)}")
    import traceback
    traceback.print_exc()
