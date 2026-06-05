#!/usr/bin/env python3
"""
HERMES TRADING SYSTEM - AUDITORIA COMPLETA
"""
import os, re, json
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path('/home/boss/Documentos/Hermes Trader/hermes-trading')
AUDIT_RULES = {
    'api_key_exposed': {'pattern': r'api_key\s*[=:]\s*["\']sk-[a-zA-Z0-9_-]{10,}', 'severity': 'critical', 'description': 'API key exposta'},
    'high_leverage': {'pattern': r'leverage\s*[=:]\s*([2-9][0-9]|[1-9][0-9][0-9])', 'severity': 'warning', 'description': 'Alavancagem > 10x'},
    'rust_unwrap': {'pattern': r'\.unwrap\(\)', 'severity': 'warning', 'description': 'Rust unwrap() pode panicar'},
}

def scan_file(file_path):
    issues = []
    try:
        with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
            content = f.read()
    except Exception as e:
        return [{'rule': 'read_error', 'severity': 'error', 'message': str(e)}]
    
    for rule_name, rule_config in AUDIT_RULES.items():
        pattern = re.compile(rule_config['pattern'], re.IGNORECASE | re.MULTILINE)
        for match in pattern.finditer(content):
            line_num = content[:match.start()].count('\n') + 1
            issues.append({
                'file': str(file_path),
                'rule': rule_name,
                'line': line_num,
                'severity': rule_config['severity'],
                'description': rule_config['description'],
                'match': match.group(0)[:50]
            })
    return issues

print("🔍 Auditando projeto...")
all_issues = []
files_scanned = 0

for root, dirs, files in os.walk(PROJECT_ROOT):
    dirs[:] = [d for d in dirs if d not in ['__pycache__', '.git', 'target', 'venv']]
    for file_name in files:
        if file_name.endswith(('.py', '.rs', '.toml', '.yaml', '.yml', '.json', '.md')):
            file_path = Path(root) / file_name
            files_scanned += 1
            issues = scan_file(file_path)
            all_issues.extend(issues)
            if issues:
                print(f"  ⚠️  {file_name}: {len(issues)} issues")

critical = [i for i in all_issues if i.get('severity') == 'critical']
warnings = [i for i in all_issues if i.get('severity') == 'warning']

print(f"\n📊 AUDITORIA COMPLETA")
print(f"Arquivos: {files_scanned}")
print(f"Críticos: {len(critical)}")
print(f"Warnings: {len(warnings)}")

if critical:
    print("\n🔴 CRÍTICOS:")
    for i in critical[:5]:
        print(f"  - {i['file']}:{i['line']} - {i['description']}")

if warnings:
    print("\n⚠️  WARNINGS:")
    for i in warnings[:10]:
        print(f"  - {i['file']}:{i['line']} - {i['description']}")
