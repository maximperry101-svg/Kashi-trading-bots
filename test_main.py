import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import main


class ProviderTests(unittest.TestCase):
 def test_xai_uses_separate_key_endpoint_and_model(self):
  with patch.dict(os.environ, {"COMPANY_AI_PROVIDER":"xai","XAI_API_KEY":"test-key","XAI_MODEL":"test-model"}, clear=True):
   with patch.object(main, "AsyncOpenAI") as factory:
    client,model=main.ai_client()
  factory.assert_called_once_with(api_key="test-key",base_url="https://api.x.ai/v1")
  self.assertIs(client,factory.return_value)
  self.assertEqual(model,"test-model")

 def test_openai_remains_default(self):
  with patch.dict(os.environ, {"OPENAI_API_KEY":"test-key"}, clear=True):
   with patch.object(main, "AsyncOpenAI") as factory:
    _,model=main.ai_client()
  factory.assert_called_once_with(api_key="test-key")
  self.assertEqual(model,"gpt-5-mini")

 def test_invalid_provider_is_rejected(self):
  with patch.dict(os.environ, {"COMPANY_AI_PROVIDER":"unknown"}, clear=True):
   with self.assertRaises(main.AIConfigurationError):
    main.ai_client()


class CycleTests(unittest.IsolatedAsyncioTestCase):
 async def test_xai_cycle_uses_existing_roles_and_safeguards(self):
  client=SimpleNamespace(responses=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(output_text="work update"))))
  with tempfile.TemporaryDirectory() as directory:
   with patch.object(main,"DB",os.path.join(directory,"events.db")), \
        patch.dict(os.environ,{"COMPANY_METERED_AI":"1","COMPANY_AI_PROVIDER":"xai","XAI_API_KEY":"test-key"},clear=True), \
        patch.object(main,"AsyncOpenAI",return_value=client):
    await main.cycle()
    events=main.status()["events"]
  self.assertEqual(client.responses.create.await_count,len(main.TEAM))
  self.assertEqual(len(events),len(main.TEAM))
  self.assertEqual(main.running["state"],"idle")
  for call in client.responses.create.await_args_list:
   self.assertEqual(call.kwargs["model"],"grok-4.7")
   self.assertIn("never place live trades",call.kwargs["input"])

 async def test_missing_xai_key_reports_error(self):
  with tempfile.TemporaryDirectory() as directory:
   with patch.object(main,"DB",os.path.join(directory,"events.db")), \
        patch.dict(os.environ,{"COMPANY_METERED_AI":"1","COMPANY_AI_PROVIDER":"xai"},clear=True):
    await main.cycle()
    self.assertEqual(main.running["state"],"error")
    self.assertIn("XAI_API_KEY",main.running["last_error"])

 async def test_metered_ai_is_opt_in(self):
  with patch.dict(os.environ,{"COMPANY_AI_PROVIDER":"xai"},clear=True), \
       patch.object(main,"local_review",new_callable=AsyncMock) as local, \
       patch.object(main,"AsyncOpenAI") as factory:
   await main.cycle()
  local.assert_awaited_once()
  factory.assert_not_called()

 async def test_missing_openai_key_keeps_local_review(self):
  with patch.dict(os.environ,{"COMPANY_METERED_AI":"1"},clear=True), \
       patch.object(main,"local_review",new_callable=AsyncMock) as local:
   await main.cycle()
  local.assert_awaited_once()


if __name__=="__main__":
 unittest.main()
