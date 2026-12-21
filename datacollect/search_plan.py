"""Bounded language and topic ranges for discovering original GitHub repositories."""
import re
from itertools import zip_longest


PROHIBITED = re.compile(
    r'(?:^|[-_./ ])(?:sqlmap|malware|exploit(?:s|db)?|ransomware|keylogger|botnet|shellcode|'
    r'backdoor|trojan|metasploit|cryptominer|remote-access-trojan|penetration-testing)(?:$|[-_./ ])', re.I)


NON_ENGINEERING = re.compile(
    r'(?:^|[-_./ ])(?:awesome|cheat[-_ ]?sheets?|tutorials?|bootcamp|interviews?|courses?|exercises?|'
    r'lessons?|learning|books?|roadmaps?|examples?|\d+[-_ ]?days|leetcode|homeworks?|coursework|'
    r'textbooks?|problem[-_ ]?sets?|(?:concepts?|problems?|assignments?)[-_. ]+(?:answers?|solutions?))'
    r'(?:$|[-_./ ])', re.I)


LANGUAGES = {'.py': 'Python', '.go': 'Go', '.rs': 'Rust', '.java': 'Java',
             '.js': 'JavaScript', '.jsx': 'JavaScript', '.mjs': 'JavaScript',
             '.ts': 'TypeScript', '.tsx': 'TypeScript', '.cs': 'C#', '.scala': 'Scala',
             '.c': 'C', '.h': 'C', '.cc': 'C++', '.cpp': 'C++', '.cxx': 'C++',
             '.hpp': 'C++', '.hh': 'C++', '.hxx': 'C++', '.C': 'C++'}
TOPICS = (
    ('database', 'Storage'), ('compiler', 'Developer Tools'), ('data-processing', 'Data Processing'),
    ('distributed-systems', 'Distributed Systems'), ('scientific-computing', 'Scientific Computing'),
    ('image-processing', 'Image Processing'), ('networking', 'Networking'), ('web-framework', 'Web Engineering'),
    ('operating-system', 'Operating Systems'), ('virtual-machine', 'Language Runtime'),
    ('storage-engine', 'Storage'), ('query-engine', 'Data Processing'), ('graphics', 'Graphics'),
    ('simulation', 'Scientific Computing'), ('observability', 'Developer Tools'), ('parser', 'Developer Tools'),
    ('file-system', 'Storage'), ('stream-processing', 'Data Processing'), ('computer-vision', 'Image Processing'),
    ('build-system', 'Developer Tools'), ('interpreter', 'Language Runtime'), ('game-engine', 'Graphics'),
    ('numerical-methods', 'Scientific Computing'), ('messaging', 'Distributed Systems'),
)
LANGUAGE_TERMS = [('language:' + name, 'Software Engineering') for name in sorted(set(LANGUAGES.values()))]
TOPIC_TERMS = [('topic:' + topic, domain) for topic, domain in TOPICS]
# Interleave languages and topics so a small run does not sample a single family.
TERMS = [term for pair in zip_longest(TOPIC_TERMS, LANGUAGE_TERMS) for term in pair if term]
RANGES = [(f'{term} stars:{stars} size:{size}', domain)
          for stars in ('>=500', '100..499', '30..99')
          for size in ('30000..89999', '5000..29999', '90000..180000')
          for term, domain in TERMS]
