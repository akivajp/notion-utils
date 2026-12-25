#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import json
import os
import subprocess

from notion_client import Client
from logzero import logger

def dump_json(data: dict):
    if subprocess.run('which jq > /dev/null', shell=True).returncode == 0:
        input_data = bytes(json.dumps(data), encoding='utf-8')
        subprocess.run('jq .', input=input_data, shell=True)
    else:
        print(json.dumps(data, indent=2))

def simplify(data: dict):
    results = data['results']
    rows = []
    for result in results:
        row = {}
        for key, value in result.items():
            if key == 'properties':
                properties = value
                for key, value in properties.items():
                    #row[key] = value['title'][0]['plain_text']
                    str_type = value['type']
                    if str_type == 'title':
                        if value['title']:
                            title = value['title'][0]
                            row[key] = title['plain_text']
                    elif str_type == 'number':
                        #if value['number']:
                        #    row[key] = value['number']
                        row[key] = value['number']
                    elif str_type == 'rich_text':
                        if value['rich_text']:
                            rich_text = value['rich_text'][0]
                            row[key] = rich_text['plain_text']
                    elif str_type == 'select':
                        if value['select']:
                            select = value['select']
                            row[key] = select['name']
                    elif str_type == 'multi_select':
                        if value['multi_select']:
                            multi_select = value['multi_select']
                            row[key] = [item['name'] for item in multi_select]
                    else:
                        row[key] = value
        rows.append(row)
    return rows

def main():
    parser = argparse.ArgumentParser(description='Dump Notion database')
    parser.add_argument(
        '--token', '-T',
        help='Notion token',
    )
    parser.add_argument(
        '--database_id', '-D',
        required=True,
        help='Notion database ID',
    )
    parser.add_argument(
        '--simplify', '-S',
        action='store_true',
        help='Simplify output',
    )
    args = parser.parse_args()
    # トークンはログに出さない
    logger.debug('args: %s', {k: v for k, v in vars(args).items() if k != 'token'})
    token = args.token
    if not token:
        token = os.getenv('NOTION_TOKEN')
    if not token:
        raise ValueError('token not found')
    client = Client(auth=token)
    res = client.databases.query(
        **{
            "database_id": args.database_id,
        }
    )
    if not args.simplify:
        dump_json(res)
    else:
        rows = simplify(res)
        dump_json(rows)

if __name__ == "__main__":
    main()
