#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MinerU 批量 PDF 解析器（pipeline/mineru/mineru_batch_parser.py）

与领域无关：对任意 PDF 目录批量调用 ``mineru`` CLI，支持并发、断点续传。
前置步骤见 pipeline/download/；输出供 pipeline/entity_extract/ 使用。
"""

import os
import sys
import time
import json
import logging
import argparse
import subprocess
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from concurrent.futures import ProcessPoolExecutor, as_completed
import signal

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('mineru_batch.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class MinerUBatchParser:
    """MinerU 批量解析器类"""
    
    def __init__(
        self,
        input_dir: str,
        output_dir: str,
        max_workers: int = 4,
        skip_existing: bool = True,
        retry_failed: bool = False,
        max_files: int = None,
        recursive: bool = True,
        backend: str = None
    ):
        """
        初始化 MinerU 批量解析器
        
        参数:
            input_dir: 输入PDF文件目录
            output_dir: 输出目录
            max_workers: 最大并发工作进程数
            skip_existing: 是否跳过已解析的文件
            retry_failed: 是否重试之前失败的文件
            max_files: 最大解析文件数量限制（None 表示无限制）
            recursive: 是否递归搜索子目录
            backend: MinerU backend 模式（如 pipeline, auto 等）
        """
        self.input_dir = Path(input_dir)
        self.output_dir = Path(output_dir)
        self.max_workers = max_workers
        self.skip_existing = skip_existing
        self.retry_failed = retry_failed
        self.max_files = max_files
        self.recursive = recursive
        self.backend = backend
        
        # 创建输出目录
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        # 状态文件路径
        self.status_file = self.output_dir / "parsing_status.json"
        self.stats_file = self.output_dir / "parsing_stats.json"
        
        # 加载或初始化状态
        self.status = self._load_status()
        self.stats = {
            'total_files': 0,
            'max_files': max_files,
            'processed': 0,
            'succeeded': 0,
            'failed': 0,
            'skipped': 0,
            'total_time': 0,
            'start_time': None,
            'end_time': None,
            'failed_files': [],
            'processing_times': {}
        }
        
        # 优雅退出标志
        self.shutdown_flag = False
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
    def _signal_handler(self, signum, frame):
        """处理退出信号"""
        logger.warning("接收到退出信号，正在保存状态并退出...")
        self.shutdown_flag = True
        self._save_status()
        self._save_stats()
        sys.exit(0)
        
    def _load_status(self) -> Dict:
        """加载处理状态"""
        if self.status_file.exists():
            try:
                with open(self.status_file, 'r', encoding='utf-8') as f:
                    return json.load(f)
            except Exception as e:
                logger.warning(f"加载状态文件失败: {e}")
        return {'completed': {}, 'failed': {}}
    
    def _save_status(self):
        """保存处理状态"""
        try:
            with open(self.status_file, 'w', encoding='utf-8') as f:
                json.dump(self.status, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.error(f"保存状态文件失败: {e}")
    
    def _save_stats(self):
        """保存统计信息"""
        try:
            with open(self.stats_file, 'w', encoding='utf-8') as f:
                json.dump(self.stats, f, indent=2, ensure_ascii=False)
            logger.info(f"统计信息已保存到: {self.stats_file}")
        except Exception as e:
            logger.error(f"保存统计文件失败: {e}")
    
    def find_pdf_files(self) -> List[Path]:
        """查找所有PDF文件"""
        logger.info(f"正在扫描目录: {self.input_dir}")
        
        if self.recursive:
            pdf_files = list(self.input_dir.rglob("*.pdf"))
        else:
            pdf_files = list(self.input_dir.glob("*.pdf"))
        
        logger.info(f"找到 {len(pdf_files)} 个PDF文件")
        return pdf_files
    
    def _is_already_parsed(self, pdf_path: Path) -> bool:
        """检查文件是否已解析"""
        rel_path = str(pdf_path.relative_to(self.input_dir))
        
        # 检查是否在已完成列表中
        if rel_path in self.status['completed']:
            return True
        
        # 检查输出文件是否存在
        # MinerU 通常会为每个PDF创建一个同名的输出目录
        output_name = pdf_path.stem
        output_path = self.output_dir / output_name
        
        if output_path.exists():
            # 检查输出目录中是否有解析结果（通常包含 .md 或其他文件）
            result_files = list(output_path.glob("**/*"))
            if len(result_files) > 0:
                return True
        
        return False
    
    def _should_skip(self, pdf_path: Path) -> bool:
        """判断是否应该跳过文件"""
        rel_path = str(pdf_path.relative_to(self.input_dir))
        
        # 如果文件已成功解析且设置为跳过已存在文件
        if self.skip_existing and self._is_already_parsed(pdf_path):
            return True
        
        # 如果文件之前失败且不重试失败文件
        if not self.retry_failed and rel_path in self.status['failed']:
            return True
        
        return False
    
    def parse_single_pdf(self, pdf_path: Path) -> Dict:
        """
        解析单个PDF文件
        
        返回:
            包含解析结果的字典
        """
        rel_path = str(pdf_path.relative_to(self.input_dir))
        
        # 检查是否应该跳过
        if self._should_skip(pdf_path):
            logger.info(f"[SKIP] {rel_path}")
            return {
                'success': True,
                'skipped': True,
                'path': rel_path,
                'time': 0
            }
        
        # 准备输出路径
        output_name = pdf_path.stem
        output_path = self.output_dir / output_name
        
        # 构建 MinerU 命令
        cmd = [
            'mineru',
            '-p', str(pdf_path),
            '-o', str(self.output_dir)
        ]
        # 如果指定了 backend，添加 -b 参数
        if self.backend:
            cmd.extend(['-b', self.backend])
        
        start_time = time.time()
        
        try:
            logger.info(f"[START] 开始解析: {rel_path}")
            
            # 执行 MinerU 命令（不设置超时）
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=False
            )
            
            elapsed_time = time.time() - start_time
            
            if result.returncode == 0:
                logger.info(f"[SUCCESS] 解析成功: {rel_path} (耗时: {elapsed_time:.2f}秒)")
                return {
                    'success': True,
                    'skipped': False,
                    'path': rel_path,
                    'time': elapsed_time,
                    'output': str(output_path)
                }
            else:
                error_msg = result.stderr if result.stderr else result.stdout
                logger.error(f"[FAILED] 解析失败: {rel_path} - {error_msg[:200]}")
                return {
                    'success': False,
                    'skipped': False,
                    'path': rel_path,
                    'time': elapsed_time,
                    'error': error_msg[:500]
                }
            
        except Exception as e:
            elapsed_time = time.time() - start_time
            logger.error(f"[ERROR] 解析出错: {rel_path} - {str(e)}")
            return {
                'success': False,
                'skipped': False,
                'path': rel_path,
                'time': elapsed_time,
                'error': str(e)
            }
    
    def process_batch(self):
        """批量处理PDF文件"""
        # 查找所有PDF文件
        pdf_files = self.find_pdf_files()
        
        if not pdf_files:
            logger.warning("未找到PDF文件")
            return
        
        # 如果设置了最大文件数限制，只处理前 N 个文件
        if self.max_files is not None and self.max_files > 0:
            if len(pdf_files) > self.max_files:
                logger.info(f"找到 {len(pdf_files)} 个文件，但限制为 {self.max_files} 个")
                pdf_files = pdf_files[:self.max_files]
        
        self.stats['total_files'] = len(pdf_files)
        self.stats['start_time'] = datetime.now().isoformat()
        
        logger.info("=" * 80)
        logger.info(f"开始批量解析")
        logger.info(f"输入目录: {self.input_dir}")
        logger.info(f"输出目录: {self.output_dir}")
        logger.info(f"文件总数: {len(pdf_files)}")
        if self.max_files:
            logger.info(f"解析上限: {self.max_files} 个文件")
        else:
            logger.info(f"解析上限: 无限制")
        logger.info(f"并发进程: {self.max_workers}")
        logger.info(f"跳过已解析: {self.skip_existing}")
        logger.info(f"重试失败: {self.retry_failed}")
        logger.info("=" * 80)
        
        batch_start_time = time.time()
        
        # 使用进程池并发处理
        with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
            # 提交所有任务
            future_to_pdf = {
                executor.submit(self.parse_single_pdf, pdf): pdf 
                for pdf in pdf_files
            }
            
            # 处理完成的任务
            for future in as_completed(future_to_pdf):
                if self.shutdown_flag:
                    logger.warning("检测到退出标志，终止处理")
                    break
                
                pdf = future_to_pdf[future]
                
                try:
                    result = future.result()
                    
                    self.stats['processed'] += 1
                    
                    if result['skipped']:
                        self.stats['skipped'] += 1
                    elif result['success']:
                        self.stats['succeeded'] += 1
                        self.status['completed'][result['path']] = {
                            'time': result['time'],
                            'timestamp': datetime.now().isoformat()
                        }
                        self.stats['processing_times'][result['path']] = result['time']
                    else:
                        self.stats['failed'] += 1
                        self.status['failed'][result['path']] = {
                            'error': result.get('error', 'Unknown error'),
                            'timestamp': datetime.now().isoformat()
                        }
                        self.stats['failed_files'].append({
                            'path': result['path'],
                            'error': result.get('error', 'Unknown error')
                        })
                    
                    # 检查是否达到解析上限（只统计成功的）
                    if self.max_files and self.stats['succeeded'] >= self.max_files:
                        logger.info(f"已达到解析上限 {self.max_files} 个文件，停止处理")
                        break
                    
                    # 定期保存状态
                    if self.stats['processed'] % 10 == 0:
                        self._save_status()
                        
                        # 打印进度
                        progress = (self.stats['processed'] / self.stats['total_files']) * 100
                        if self.max_files:
                            logger.info(f"进度: {self.stats['processed']}/{self.stats['total_files']} "
                                      f"({progress:.1f}%) - "
                                      f"成功: {self.stats['succeeded']}/{self.max_files}, "
                                      f"失败: {self.stats['failed']}, "
                                      f"跳过: {self.stats['skipped']}")
                        else:
                            logger.info(f"进度: {self.stats['processed']}/{self.stats['total_files']} "
                                      f"({progress:.1f}%) - "
                                      f"成功: {self.stats['succeeded']}, "
                                      f"失败: {self.stats['failed']}, "
                                      f"跳过: {self.stats['skipped']}")
                
                except Exception as e:
                    logger.error(f"处理结果时出错: {pdf} - {e}")
                    self.stats['failed'] += 1
        
        # 计算总时间
        batch_end_time = time.time()
        total_time = batch_end_time - batch_start_time
        self.stats['total_time'] = total_time
        self.stats['end_time'] = datetime.now().isoformat()
        
        # 保存最终状态和统计
        self._save_status()
        self._save_stats()
        
        # 打印总结
        self._print_summary()
    
    def _print_summary(self):
        """打印处理摘要"""
        logger.info("=" * 80)
        logger.info("批量解析完成")
        logger.info("=" * 80)
        logger.info(f"总文件数: {self.stats['total_files']}")
        if self.max_files:
            logger.info(f"解析上限: {self.max_files} 个文件")
        logger.info(f"已处理: {self.stats['processed']}")
        logger.info(f"成功: {self.stats['succeeded']}")
        logger.info(f"失败: {self.stats['failed']}")
        logger.info(f"跳过: {self.stats['skipped']}")
        logger.info(f"总耗时: {timedelta(seconds=int(self.stats['total_time']))}")
        
        if self.stats['succeeded'] > 0:
            avg_time = sum(self.stats['processing_times'].values()) / len(self.stats['processing_times'])
            logger.info(f"平均处理时间: {avg_time:.2f}秒/文件")
        
        logger.info("=" * 80)
        
        if self.stats['failed_files']:
            logger.info(f"\n失败文件列表 ({len(self.stats['failed_files'])}个):")
            for failed in self.stats['failed_files'][:10]:  # 只显示前10个
                logger.info(f"  - {failed['path']}: {failed['error'][:100]}")
            if len(self.stats['failed_files']) > 10:
                logger.info(f"  ... 还有 {len(self.stats['failed_files']) - 10} 个失败文件")
            logger.info(f"\n详细信息请查看: {self.stats_file}")


def main():
    """主函数"""
    parser = argparse.ArgumentParser(
        description='MinerU 批量 PDF 解析器',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例用法:
  # 基本用法
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/
  
  # 使用8个并发进程
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/ -w 8
  
  # 限制只解析前100个文件
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/ --max-files 100
  
  # 不跳过已解析文件，重新解析所有文件
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/ --no-skip
  
  # 重试之前失败的文件
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/ --retry-failed
  
  # 只处理当前目录，不递归子目录
  python mineru_batch_parser.py -p pdfs/ -o parsed_output/ --no-recursive
  
  # 后台运行（使用 nohup）
  nohup python mineru_batch_parser.py -p pdfs/ -o parsed_output/ > mineru.out 2>&1 &
        """
    )
    
    parser.add_argument(
        '-p',
        required=True,
        help='输入PDF文件目录'
    )
    
    parser.add_argument(
        '-o',
        required=True,
        help='输出目录'
    )
    
    parser.add_argument(
        '-w', '--workers',
        type=int,
        default=4,
        help='最大并发工作进程数（默认: 4）'
    )
    
    parser.add_argument(
        '--no-skip',
        action='store_true',
        help='不跳过已解析的文件，重新解析所有文件'
    )
    
    parser.add_argument(
        '--retry-failed',
        action='store_true',
        help='重试之前失败的文件'
    )
    
    parser.add_argument(
        '--max-files',
        type=int,
        default=None,
        help='最大解析文件数量限制（默认: 无限制）'
    )
    
    parser.add_argument(
        '--no-recursive',
        action='store_true',
        help='不递归搜索子目录'
    )
    
    parser.add_argument(
        '-b', '--backend',
        default='pipeline',
        help='MinerU backend 模式（如 pipeline, auto 等，默认不指定）'
    )
    
    args = parser.parse_args()
    
    # 检查输入目录是否存在
    if not Path(args.p).exists():
        logger.error(f"输入目录不存在: {args.p}")
        sys.exit(1)
    
    # 检查 mineru 命令是否可用
    try:
        result = subprocess.run(
            ['mineru', '--version'],
            capture_output=True,
            timeout=5
        )
        if result.returncode != 0:
            logger.warning("无法执行 mineru 命令，请确保已正确安装 MinerU")
    except (subprocess.TimeoutExpired, FileNotFoundError):
        logger.error("未找到 mineru 命令，请先安装 MinerU")
        logger.error("安装方法: pip install magic-pdf")
        sys.exit(1)
    
    # 创建解析器并开始处理
    parser_instance = MinerUBatchParser(
        input_dir=args.p,
        output_dir=args.o,
        max_workers=args.workers,
        skip_existing=not args.no_skip,
        retry_failed=args.retry_failed,
        max_files=args.max_files,
        recursive=not args.no_recursive,
        backend=args.backend
    )
    
    try:
        parser_instance.process_batch()
    except KeyboardInterrupt:
        logger.warning("\n用户中断，正在保存状态...")
        parser_instance._save_status()
        parser_instance._save_stats()
    except Exception as e:
        logger.error(f"处理过程中出现错误: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
