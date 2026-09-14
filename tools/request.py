#!/usr/bin/python3
# coding=utf-8

#   Copyright 2025 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" Method """

import io
import threading
import http.cookies

import requests  # pylint: disable=E0401

from pylon.core.tools import log  # pylint: disable=E0611,E0401,W0611
from pylon.core.tools import web  # pylint: disable=E0611,E0401,W0611


class RequestThread(threading.Thread):  # pylint: disable=R0903
    """ Watch running process """

    def __init__(self, stream_node, input_stream_id, output_stream_id, interface_config):
        super().__init__(daemon=True)
        #
        self.stream_node = stream_node
        #
        self.input_stream_id = input_stream_id
        self.output_stream_id = output_stream_id
        #
        self.interface_config = interface_config

    def run(self):
        """ Run thread """
        emitter = self.stream_node.get_emitter(self.output_stream_id)
        consumer = self.stream_node.get_consumer(
            self.input_stream_id,
            timeout=self.interface_config.get("proxy_consumer_timeout", 600),
        )
        iterator = iter(consumer)
        #
        response = None
        #
        try:
            request = next(iterator)
            #
            if isinstance(request["files"], dict):
                for key in list(request["files"]):
                    file_info = list(request["files"][key])
                    file_info[1] = io.BytesIO(file_info[1])
                    file_info = tuple(file_info)
            #
            additional_headers = self.interface_config.get("wam_additional_headers", {})
            #
            token_response = requests.post(
                self.interface_config.get("wam_auth_endpoint"),
                headers=additional_headers,
                data={
                    "userid": self.interface_config.get("wam_userid"),
                    "password": self.interface_config.get("wam_password"),
                },
                verify=self.interface_config.get("proxy_ssl_verify"),
                timeout=(
                    self.interface_config.get("proxy_connect_timeout"),
                    self.interface_config.get("proxy_read_timeout"),
                ),
            )
            #
            token_response.raise_for_status()
            #
            wam_token = token_response.text
            #
            cookie_obj = http.cookies.SimpleCookie()
            cookie_obj.load(wam_token)
            #
            request["headers"]["Cookie"] = cookie_obj.output(header="", attrs="", sep=";").strip()
            request["headers"].update(additional_headers)
            #
            request["params"] = dict(request["params"])  # incoming params are immutable
            request["params"]["api-version"] = self.interface_config.get("wam_api_version")
            #
            target_url = "/".join([
                self.interface_config.get("wam_inference_endpoint").rstrip("/"),
                request["url"].lstrip("/"),
            ])
            #
            response = requests.request(
                method=request["method"],
                url=target_url,
                params=request["params"],
                headers=request["headers"],
                data=request["data"],
                json=request["json"],
                files=request["files"],
                stream=True,
                allow_redirects=False,
                verify=self.interface_config.get("proxy_ssl_verify", False),
                timeout=(
                    self.interface_config.get("proxy_connect_timeout", 100),
                    self.interface_config.get("proxy_read_timeout", 600),
                ),
            )
            #
            emitter.chunk({
                "headers": response.headers,
                "status_code": response.status_code,
            })
            #
            for chunk in response.iter_content(
                    chunk_size=self.interface_config.get("proxy_chunk_size", None),
            ):
                if chunk:
                    emitter.chunk(chunk)
        except BaseException as exception:  # pylint: disable=W0718
            emitter.exception(exception_info=str(exception))
        else:
            emitter.end()
        finally:
            if response is not None:
                response.close()
